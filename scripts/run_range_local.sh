#!/usr/bin/env bash
# Process any date range in 7-day batches (download -> ETL -> delete raw), restart-safe.
# usage: run_range_local.sh START END [LABEL_PREFIX] [WAIT_FOR_PATTERN]
#   e.g. run_range_local.sh 2024-05-01 2025-01-31 y "ANALYSIS DONE"
# With WAIT_FOR_PATTERN it first waits until that line appears in ~/gha-data/logs/analysis.log
# (so it never competes with the model jobs for CPU and memory).
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
D="$HOME/gha-data"; LOG="$D/logs/run_summaries.log"; mkdir -p "$D/logs"; touch "$LOG"
START="$1"; LAST="$2"; PFX="${3:-r}"; WAIT="${4:-}"
stamp() { date -u +%H:%M:%S; }
done_label() { grep -q "\"label\": \"$1\"" "$LOG"; }

if [ -n "$WAIT" ]; then
  echo "[$(stamp)] waiting for '$WAIT' in analysis.log"
  until grep -q "$WAIT" "$D/logs/analysis.log" 2>/dev/null || ! pgrep -f run_analysis_local.sh >/dev/null; do sleep 30; done
fi

echo "[$(stamp)] range $START..$LAST in 7-day batches"
s="$START"
while [ "$(date -d "$s" +%s)" -le "$(date -d "$LAST" +%s)" ]; do
  e=$(date -I -d "$s + 6 day")
  [ "$(date -d "$e" +%s)" -gt "$(date -d "$LAST" +%s)" ] && e="$LAST"
  L="$PFX-$s"
  if done_label "$L"; then echo "  skip $L"
  else
    echo "[$(stamp)] $L ($s..$e)"
    bash "$HERE/run_local_batch.sh" "$s" "$e" "$L" 12 || { echo "FAILED $L - stopping"; exit 1; }
    df -h "$HOME" | tail -1
  fi
  s=$(date -I -d "$e + 1 day")
done
echo "[$(stamp)] RANGE DONE $START..$LAST"
