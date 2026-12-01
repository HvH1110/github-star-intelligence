#!/usr/bin/env bash
# One ETL batch end to end: download raw files -> Dataproc ETL job -> delete the raw files.
# Run it on the loader VM inside tmux, so it survives a closed SSH window.
#
# usage: run_batch.sh START_DATE END_DATE CLUSTER LABEL [keep]
#   e.g. run_batch.sh 2025-03-01 2025-03-07 gha-b week1-B
#   add "keep" as 5th argument to keep the raw files (e.g. to rerun the same week on cluster A)
# needs: export BUCKET=your-bucket-name  REGION=asia-southeast1
set -euo pipefail
START="$1"; END="$2"; CLUSTER="$3"; LABEL="$4"; KEEP="${5:-}"
: "${BUCKET:?set BUCKET}"; REGION="${REGION:-asia-southeast1}"
HERE="$(cd "$(dirname "$0")" && pwd)"
RAW="gs://$BUCKET/raw-buffer"

# 1. download (skips nothing: re-downloading a day just overwrites it)
if [ "${SKIP_DOWNLOAD:-0}" != "1" ]; then
  "$HERE/download_range.sh" "$START" "$END" "$RAW" 8
fi

# 2. input list: one glob per day, comma-separated (etl.py splits on commas)
INPUT=""; d="$START"
while [ "$(date -d "$d" +%s)" -le "$(date -d "$END" +%s)" ]; do
  INPUT="${INPUT:+$INPUT,}$RAW/$d-*.json.gz"
  d=$(date -I -d "$d + 1 day")
done

# 3. ETL on Dataproc; timings also land in gs://$BUCKET/tables/_runs
echo "[$(date -u +%H:%M:%S)] submitting $LABEL to $CLUSTER"
gcloud dataproc jobs submit pyspark "gs://$BUCKET/code/etl.py" \
  --cluster="$CLUSTER" --region="$REGION" \
  -- --input "$INPUT" --output "gs://$BUCKET/tables" \
     --salt-file "gs://$BUCKET/secret/salt.txt" --label "$LABEL"

# 4. free the storage budget
if [ "$KEEP" != "keep" ]; then
  d="$START"
  while [ "$(date -d "$d" +%s)" -le "$(date -d "$END" +%s)" ]; do
    gcloud storage rm "$RAW/$d-*.json.gz" --quiet || true
    d=$(date -I -d "$d + 1 day")
  done
  echo "raw files for $START..$END deleted"
fi
