#!/usr/bin/env bash
# Runs after the Feb-Apr ETL (waits for "ALL DONE" in master.log), unattended:
#   1. single-machine pandas baseline (A1)      -> ~/gha-data/results/baseline.json
#   2. models.py: train Feb-Mar, test April     -> ~/gha-data/models
#   3. graph.py: PageRank/TrustRank on Feb-Apr  -> ~/gha-data/graph
# Logs: ~/gha-data/logs/analysis.log   usage: run_analysis_local.sh [sample files for the baseline...]
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"; P="$HERE/.."
D="$HOME/gha-data"; L="$D/logs"; mkdir -p "$D/results" "$L"
source "$HOME/bigdata-tools/env.sh"
stamp() { date -u +%H:%M:%S; }

until grep -qE 'ALL DONE|FAILED' "$L/master.log" 2>/dev/null || ! pgrep -f run_all_local.sh >/dev/null; do sleep 30; done
if ! grep -q 'ALL DONE' "$L/master.log"; then echo "[$(stamp)] ETL did not finish cleanly - not starting analysis"; exit 1; fi

echo "[$(stamp)] 1/3 pandas baseline"
if [ "$#" -gt 0 ]; then
  python "$HERE/single_machine_baseline.py" --files "$@" --out "$D/results/baseline.json" --ram-gb 8 2>&1 | grep -E 'MEASURED|ESTIMATE|failed'
fi

echo "[$(stamp)] 2/3 models"
spark-submit --master 'local[12]' --driver-memory 5g --conf spark.ui.showConsoleProgress=false \
  "$P/models.py" --tables "$D/tables" --out "$D/models" --split 2025-04-01 --end 2025-05-01 --label final \
  2> "$L/models.stderr.log" | grep -E 'METRICS' | tee "$D/results/model_metrics.jsonl"

echo "[$(stamp)] 3/3 graph"
spark-submit --master 'local[12]' --driver-memory 5g --conf spark.ui.showConsoleProgress=false \
  "$P/graph.py" --tables "$D/tables" --out "$D/graph" --start 2025-02-01 --end 2025-05-01 --label final \
  2> "$L/graph.stderr.log" | grep -E 'GRAPH|iter' | tee "$D/results/graph_log.txt"
cp "$D"/graph/suspects_csv/*.csv "$D/results/suspects_top100.csv" 2>/dev/null
echo "[$(stamp)] ANALYSIS DONE"
