# GCP setup and run order

Run the setup commands in **Cloud Shell** (console.cloud.google.com, the `>_` button at the top right): it already has `gcloud`.
Long downloads and job submissions run on a small **loader VM** inside `tmux`, so a closed browser tab does not stop them.

Replace `MY_BUCKET` with a globally unique name, e.g. `gha-<groupname>-2026`.

## 0. Before anything: budget alert

Console → **Billing → Budgets & alerts → Create budget**. Set the amount to your credit total, with alerts at 50%, 90% and 100%.

## 1. Project basics (Cloud Shell)

```bash
export PROJECT=$(gcloud config get-value project)
export REGION=asia-southeast1 ZONE=asia-southeast1-b BUCKET=MY_BUCKET
gcloud services enable dataproc.googleapis.com compute.googleapis.com storage.googleapis.com
```

**Check your CPU quota first:** Console → IAM & Admin → **Quotas**, filter `CPUs` and `N2 CPUs` for `asia-southeast1`.
A free-trial account is limited to a few vCPUs at once (check the number on your quota page); use the "small quota" cluster profile below if so.

## 2. Bucket, lifecycle rule, code and salt

```bash
gcloud storage buckets create gs://$BUCKET --location=$REGION --uniform-bucket-level-access

# safety net: anything in raw-buffer/ older than 2 days is deleted automatically
cat > lifecycle.json <<'EOF'
{"rule": [{"action": {"type": "Delete"}, "condition": {"age": 2, "matchesPrefix": ["raw-buffer/"]}}]}
EOF
gcloud storage buckets update gs://$BUCKET --lifecycle-file=lifecycle.json

# secret salt for hashing user ids: never commit it, never put it in the report
openssl rand -base64 32 > salt.txt
gcloud storage cp salt.txt gs://$BUCKET/secret/salt.txt && rm salt.txt
```

Upload the code (use the Cloud Shell **Upload** menu to get `etl.py` and the `scripts/` folder into Cloud Shell first):

```bash
gcloud storage cp etl.py gs://$BUCKET/code/etl.py
```

## 3. Dataproc clusters A and B

Same machine type in both, only the worker count changes, so runtime differences come from scale-out.
`--max-idle=30m` deletes a forgotten cluster after 30 idle minutes. Labels let you split the bill per cluster.

**Standard profile**

```bash
for C in a:2 b:4; do NAME=gha-${C%%:*}; W=${C##*:}
  gcloud dataproc clusters create $NAME --region=$REGION --zone=$ZONE \
    --image-version=2.2-debian12 \
    --master-machine-type=n2-standard-4 --master-boot-disk-size=100GB \
    --worker-machine-type=n2-standard-4 --worker-boot-disk-size=100GB --num-workers=$W \
    --max-idle=30m --labels=project=gha,cluster=$NAME
done
```

**Small quota profile** (if the quota page shows only a few vCPUs): create one cluster at a time and delete it before the next.

```bash
gcloud dataproc clusters create gha-a --region=$REGION --zone=$ZONE --image-version=2.2-debian12 \
  --master-machine-type=e2-standard-2 --worker-machine-type=e2-standard-2 --num-workers=2 \
  --master-boot-disk-size=50GB --worker-boot-disk-size=50GB --max-idle=30m --labels=project=gha,cluster=gha-a
# cluster B: same command with gha-b and --num-workers=3 (stay within your quota)
```

## 4. Loader VM

```bash
gcloud compute instances create gha-loader --zone=$ZONE --machine-type=e2-standard-2 \
  --boot-disk-size=30GB --image-family=debian-12 --image-project=debian-cloud \
  --scopes=cloud-platform --labels=project=gha
gcloud compute scp scripts/*.sh gha-loader:~ --zone=$ZONE
gcloud compute ssh gha-loader --zone=$ZONE
```

On the VM:

```bash
sudo apt-get install -y tmux && chmod +x *.sh
tmux new -s gha          # detach with Ctrl-b then d, come back with: tmux attach -t gha
export BUCKET=MY_BUCKET REGION=asia-southeast1
```

If a job submit says *permission denied*, give the VM's service account the **Dataproc Editor** and **Storage Admin** roles (IAM page), then retry.

## 5. Run order (March 2025, never more than ~30 GB of raw data in the bucket)

| # | Command (on the VM, inside tmux) | Purpose |
|---|---|---|
| 1 | `./run_batch.sh 2025-03-12 2025-03-12 gha-a day-A keep` | 1 day on A |
| 2 | `SKIP_DOWNLOAD=1 ./run_batch.sh 2025-03-12 2025-03-12 gha-b day-B` | same day on B, then delete raw |
| 3 | `./run_batch.sh 2025-03-01 2025-03-07 gha-a week1-A keep` | 1 week on A |
| 4 | `SKIP_DOWNLOAD=1 ./run_batch.sh 2025-03-01 2025-03-07 gha-b week1-B` | same week on B, then delete raw |
| 5 | `./run_batch.sh 2025-03-08 2025-03-14 gha-b week2-B` | rest of March on B |
| 6 | `./run_batch.sh 2025-03-15 2025-03-21 gha-b week3-B` | |
| 7 | `./run_batch.sh 2025-03-22 2025-03-31 gha-b week4-B` | 10 days, ≈ 26 GB raw |

After run 4 you can delete cluster A. Runs 4–7 together are the full month on B (sum their times).
With the small quota profile, run 1 and 3 on A, delete A, create B, then run 2 and 4 *without* `SKIP_DOWNLOAD=1`.

Each run appends one line to `gs://$BUCKET/tables/_runs/` (rows per table, seconds, cores). Read them with:

```bash
gcloud storage cat "gs://$BUCKET/tables/_runs/*.json"
```

## 6. Cost evidence for the report

Console → **Billing → Reports**: group by **SKU**, filter label `project=gha` (and `cluster=gha-a` / `gha-b`).
Screenshot it per day. Billing data can lag by up to a day, so check it again on Friday.

## 7. When everything is submitted

```bash
gcloud dataproc clusters delete gha-a --region=$REGION --quiet
gcloud dataproc clusters delete gha-b --region=$REGION --quiet
gcloud compute instances delete gha-loader --zone=$ZONE --quiet
gcloud storage rm -r gs://$BUCKET    # only after you have copied any results you want to keep
```
