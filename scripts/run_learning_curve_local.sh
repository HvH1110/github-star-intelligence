#!/usr/bin/env bash
# Learning curve: does more training history give better recommendations?
# Same test set for every run (April 2025 stars of users/repos that pass the filters in Feb-Mar 2025,
# --ref-start), only the training window grows: 1 week ... 11 months before 1 April 2025.
# Results: ~/gha-data/results/learning_curve.jsonl (one METRICS line per method per window)
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"; P="$HERE/.."
D="$HOME/gha-data"; L="$D/logs"; R="$D/results"; mkdir -p "$R" "$L" "$D/exp-models"
source "$HOME/bigdata-tools/env.sh"
stamp() { date -u +%H:%M:%S; }
for w in 1w:2025-03-25 2w:2025-03-18 1m:2025-03-01 2m:2025-02-01 4m:2024-12-01 6m:2024-10-01 11m:2024-05-01; do
  name="${w%%:*}"; start="${w#*:}"
  echo "[$(stamp)] LC $name: training from $start"
  spark-submit --master 'local[12]' --driver-memory "${DRIVER_MEM:-5g}" --conf spark.ui.showConsoleProgress=false \
    "$P/models.py" --tables "$D/tables" --out "$D/exp-models/lc-$name" \
    --start "$start" --ref-start 2025-02-01 --stars-cache "$D/exp-models/stars_first" --split 2025-04-01 --end 2025-05-01 --label "lc-$name" \
    2> "$L/lc-$name.stderr.log" | grep -E 'METRICS' | tee -a "$R/learning_curve.jsonl" \
    || echo "[$(stamp)] LC $name FAILED (see $L/lc-$name.stderr.log)"
  grep -q OutOfMemoryError "$L/lc-$name.stderr.log" && echo "[$(stamp)] LC $name OutOfMemoryError"
  rm -rf "$D/exp-models/lc-$name/_checkpoints" "$D/spark-tmp"/* 2>/dev/null
done
echo "[$(stamp)] LC DONE"
