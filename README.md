# GitHub Star Intelligence

MSIS406 Big Data in Cloud Computing, final project.

A repository recommender and a fake-star detector built on one full year of [GH Archive](https://www.gharchive.org): May 2024 – April 2025, 8,760 hourly files, 1,816,609,570 events, about 847 GB gzipped. Everything runs on one PC (WSL Ubuntu, 12 cores, 8 GB RAM for Linux) with Apache Spark 3.5. The results are served from Cassandra 5.0.

## Results (measured)

| What | Result |
|---|---|
| ETL of the full year | 2.75 h in 60 batches, median 192,707 events/s per weekly batch, 0 missing hours, 6.1 GB of Parquet |
| Core scaling (one day, 6.0 M events) | 212 s on 1 core → 43 s on 12 cores (4.9×); Amdahl fit ≈ 12% serial |
| Single machine without Spark | pandas needs 8.64 GB of RAM to load one hour (280,259 events) |
| Recommenders (train Feb–Mar 2025, test April 2025, 20,000 users) | Recall@10: popularity 0.0176, **item-to-item 0.0289**, ALS 0.0265 |
| Learning curve | item-to-item Recall@10 0.0069 (1 week) → 0.0333 (11 months); ALS runs out of memory at 11 months |
| Fake-star detector (PageRank vs TrustRank, Feb–Apr 2025) | 7.23 M nodes, 38.3 M edges, 581 s; 18 of the top 20 suspects were later deleted or lost most of their stars |
| Serving (Cassandra, one node) | 17.5 M rows loaded in 187 s; reads p50 0.88 ms, p99 2.05 ms |

Cloud cost is an **estimate**, not a run: `scripts/cost_estimate.py` → `results/csv/cost_estimate.csv`.

## Repository layout

| Path | What it is |
|---|---|
| `etl.py` | Spark ETL: hourly `.json.gz` → Parquet tables `stars`, `forks`, `pr_activity`, `repo_meta`, plus `qa_hourly_counts` and per-run timings |
| `models.py` | Popularity, item-to-item cosine and implicit ALS; time split, Recall@K, nDCG@K, coverage, top-1% share |
| `graph.py` | User–repo star graph, PageRank and TrustRank, spam mass, top-100 suspects |
| `load_cassandra.py` | Loads the model and graph outputs into six Cassandra tables (Spark Cassandra Connector) |
| `query_demo.py` | Live demo and latency benchmark against Cassandra |
| `scripts/` | Setup, run and analysis scripts (see below) |
| `results/` | Every measured number used in the report: run logs, metrics, CSV tables, charts, audit |
| `gcp_setup.md`, `scripts/run_batch.sh`, `scripts/download_range.sh` | The original Dataproc design; not deployed, kept for reference |

## Reproduce

All commands run inside WSL Ubuntu from this folder. Data lives in `~/gha-data` (not in the repository).

```bash
# 1. Tools (no sudo): JDK 17, Python 3.11 venv with PySpark 3.5, pandas, cassandra-driver
bash scripts/setup_local_wsl.sh
source ~/bigdata-tools/env.sh
pip install matplotlib          # only for scripts/make_charts.py

# 2. ETL in weekly batches: download -> Spark ETL -> delete raw files (restart-safe)
#    Creates ~/gha-data/salt.txt on first run. It hashes user ids: never commit or share it.
bash scripts/run_range_local.sh 2025-02-01 2025-04-30 w      # the 3 months the models need
bash scripts/run_range_local.sh 2024-05-01 2025-01-31 y      # optional: rest of the year
bash scripts/fix_missing_local.sh                            # re-fetch hours whose download failed

#    Quick test on one day instead (keeps the raw files):
bash scripts/run_local_batch.sh 2025-03-12 2025-03-12 day-test 12 keep

# 3. Models (train Feb-Mar, test April 2025) and PageRank/TrustRank (Feb-Apr 2025)
bash scripts/run_models_graph_local.sh
bash scripts/run_learning_curve_local.sh                    # optional, several hours

# 4. Serving: install/start Cassandra, load the results, benchmark
bash scripts/setup_cassandra_wsl.sh
bash scripts/run_serving_local.sh

# 5. Demo
python query_demo.py similar pytorch/pytorch
python query_demo.py popular
python query_demo.py suspects
python query_demo.py bench 2000

# 6. Charts, cost estimate and fake-star audit (the audit needs a logged-in GitHub CLI)
python scripts/make_charts.py
python scripts/cost_estimate.py
python scripts/audit_top20.py && python scripts/audit_table.py
```

Other helpers: `scripts/run_all_local.sh` (scaling experiments + Feb–Apr ETL in one go), `scripts/single_machine_baseline.py` (pandas baseline), `scripts/dataset_summary.py`, `scripts/check_tables.py`, `scripts/show_runs.sh` and `scripts/live_status.sh` (progress).

Memory notes: the ETL driver needs 5 GB (4 GB ran out of memory on the week of 1 May 2024). Item-to-item caps each user at 50 stars when generating pairs.

## Privacy

User ids are replaced by the first 16 hex characters of SHA-256(secret salt + id), and logins are dropped after the `[bot]` filter. The salt is never stored in this repository. Repository names in `results/` are public GitHub data.

## AI use

Claude (Anthropic), through Claude Code, helped write and debug the code, run the jobs and draft the documents. Every number above comes from the files in `results/`. The report's AI-use statement has the details.
