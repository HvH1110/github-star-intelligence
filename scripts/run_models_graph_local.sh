#!/usr/bin/env bash
# Final models (train Feb-Mar, test April 2025) and PageRank/TrustRank on Feb-Apr 2025.
# Logs: ~/gha-data/logs/analysis.log (+ models/graph stderr logs)
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"; P="$HERE/.."
D="$HOME/gha-data"; L="$D/logs"; mkdir -p "$D/results" "$L"
source "$HOME/bigdata-tools/env.sh"
stamp() { date -u +%H:%M:%S; }

echo "[$(stamp)] 2/3 models (Spark temp: ${SPARK_LOCAL_DIRS:-/tmp})"
spark-submit --master 'local[12]' --driver-memory "${DRIVER_MEM:-4g}" --conf spark.ui.showConsoleProgress=false \
  "$P/models.py" --tables "$D/tables" --out "$D/models" --start 2025-02-01 --split 2025-04-01 --end 2025-05-01 \
  --label final 2> "$L/models.stderr.log" | grep -E 'METRICS' | tee "$D/results/model_metrics.jsonl"

echo "[$(stamp)] 3/3 graph"
spark-submit --master 'local[12]' --driver-memory "${DRIVER_MEM:-4g}" --conf spark.ui.showConsoleProgress=false \
  "$P/graph.py" --tables "$D/tables" --out "$D/graph" --start 2025-02-01 --end 2025-05-01 --label final \
  2> "$L/graph.stderr.log" | grep -E 'GRAPH|iter' | tee "$D/results/graph_log.txt"
cp "$D"/graph/suspects_csv/*.csv "$D/results/suspects_top100.csv" 2>/dev/null
rm -rf "$D/spark-tmp"/* 2>/dev/null
echo "[$(stamp)] ANALYSIS DONE"
