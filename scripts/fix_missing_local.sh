#!/usr/bin/env bash
# Repair pass: re-process every day listed in ~/gha-data/missing_hours.txt whose hour
# really exists on the server (a failed download, not a real gap in GH Archive).
# Re-running a whole day overwrites only that date's partitions, so the tables end up complete.
# usage: fix_missing_local.sh [WAIT_FOR_PATTERN_IN_year.log]
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"; D="$HOME/gha-data"; M="$D/missing_hours.txt"
stamp() { date -u +%H:%M:%S; }
if [ -n "${1:-}" ]; then
  until grep -q "$1" "$D/logs/year.log" 2>/dev/null || ! pgrep -f run_range_local.sh >/dev/null; do sleep 30; done
fi
[ -s "$M" ] || { echo "[$(stamp)] FIX: nothing to repair"; exit 0; }
mv "$M" "$M.being-fixed"
days=""
for f in $(sort -u "$M.being-fixed"); do
  if curl -sfI "https://data.gharchive.org/$f" >/dev/null; then days="$days ${f:0:10}"
  else echo "[$(stamp)] FIX: $f does not exist on the server (real gap, kept as missing)"; fi
done
for d in $(echo $days | tr ' ' '\n' | sort -u); do
  echo "[$(stamp)] FIX: re-processing $d"
  bash "$HERE/run_local_batch.sh" "$d" "$d" "fix-$d" 12 || echo "FAILED fix-$d"
done
cat "$M.being-fixed" >> "$D/missing_hours.fixed"; rm -f "$M.being-fixed"
[ -s "$M" ] && echo "[$(stamp)] FIX: still missing after repair: $(tr '\n' ' ' < "$M")"
echo "[$(stamp)] FIX DONE"
