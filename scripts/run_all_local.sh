#!/usr/bin/env bash
# Full local pipeline for the report, safe to restart: finished runs are skipped.
#   Part 1  scaling experiments on 12 March 2025 (needs that day's raw files kept)
#           - core scaling: 1, 2, 4, 8, 12 cores on 1 day
#           - size scaling: 1 hour on 12 cores (1 day and 1 week come from part 2)
#           output: ~/gha-data/exp-tables (separate from the real tables)
#   Part 2  Feb 1 - Apr 30 2025, 7 days per batch: download -> ETL -> delete raw
#           output: ~/gha-data/tables
# usage: run_all_local.sh            (logs: ~/gha-data/logs/)
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
D="$HOME/gha-data"; LOG="$D/logs/run_summaries.log"; mkdir -p "$D/logs"; touch "$LOG"
source "$HOME/bigdata-tools/env.sh"
done_label() { grep -q "\"label\": \"$1\"" "$LOG"; }
stamp() { date -u +%H:%M:%S; }

echo "[$(stamp)] part 1: scaling experiments"
for c in 1 2 4 8 12; do
  L="scale-day-${c}c"
  if done_label "$L"; then echo "  skip $L"; continue; fi
  echo "[$(stamp)] $L"
  OUT="$D/exp-tables" SKIP_DOWNLOAD=1 bash "$HERE/run_local_batch.sh" 2025-03-12 2025-03-12 "$L" "$c" keep
done
L="size-hour-12c"
if ! done_label "$L"; then
  echo "[$(stamp)] $L"
  spark-submit --master "local[12]" --driver-memory 5g --conf spark.ui.showConsoleProgress=false \
    "$HERE/../etl.py" --input "$D/raw/2025-03-12-14.json.gz" --output "$D/exp-tables" \
    --salt-file "$D/salt.txt" --label "$L" 2> "$D/logs/$L.stderr.log" | tee -a "$LOG"
fi

echo "[$(stamp)] part 2: Feb-Apr 2025 in 7-day batches"
s=2025-02-01; last=2025-04-30
while [ "$(date -d "$s" +%s)" -le "$(date -d "$last" +%s)" ]; do
  e=$(date -I -d "$s + 6 day")
  [ "$(date -d "$e" +%s)" -gt "$(date -d "$last" +%s)" ] && e="$last"
  L="w-$s"
  if done_label "$L"; then echo "  skip $L"
  else
    echo "[$(stamp)] $L ($s..$e)"
    bash "$HERE/run_local_batch.sh" "$s" "$e" "$L" 12 || { echo "FAILED $L - stopping"; exit 1; }
    df -h "$HOME" | tail -1
  fi
  s=$(date -I -d "$e + 1 day")
done
echo "[$(stamp)] ALL DONE"
du -sh "$D/tables"/*
