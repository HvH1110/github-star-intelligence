#!/usr/bin/env bash
# Local version of run_batch.sh (WSL Ubuntu): download -> Spark ETL (local mode) -> delete raw.
#
# usage: run_local_batch.sh START_DATE END_DATE LABEL [CORES] [keep]
#   e.g. run_local_batch.sh 2025-03-12 2025-03-12 day-12cores 12 keep
#        SKIP_DOWNLOAD=1 run_local_batch.sh 2025-03-12 2025-03-12 day-4cores 4 keep
# Data lives in ~/gha-data (WSL disk, much faster than /mnt/c):
#   ~/gha-data/raw/      hourly .json.gz waiting for the ETL (deleted afterwards unless "keep")
#   ~/gha-data/tables/   ETL output (+ _runs/ with timings)
#   ~/gha-data/salt.txt  secret salt, created on first run - never share or commit it
set -euo pipefail
START="$1"; END="$2"; LABEL="$3"; CORES="${4:-12}"; KEEP="${5:-}"
HERE="$(cd "$(dirname "$0")" && pwd)"
D="$HOME/gha-data"; RAW="$D/raw"; mkdir -p "$RAW" "$D/logs"
source "$HOME/bigdata-tools/env.sh"
[ -s "$D/salt.txt" ] || { head -c 32 /dev/urandom | base64 > "$D/salt.txt"; chmod 600 "$D/salt.txt"; }

days=(); d="$START"
while [ "$(date -d "$d" +%s)" -le "$(date -d "$END" +%s)" ]; do days+=("$d"); d=$(date -I -d "$d + 1 day"); done

if [ "${SKIP_DOWNLOAD:-0}" != "1" ]; then
  t0=$(date +%s)
  for d in "${days[@]}"; do
    seq 0 23 | xargs -P 8 -I{} sh -c '
      f="'"$d"'-{}.json.gz"; [ -s "'"$RAW"'/$f" ] && exit 0
      curl -sf --retry 3 --retry-delay 5 -o "'"$RAW"'/$f.part" "https://data.gharchive.org/$f" \
        && mv "'"$RAW"'/$f.part" "'"$RAW"'/$f" \
        || { rm -f "'"$RAW"'/$f.part"; echo "$f" >> "'"$D"'/missing_hours.txt"; echo "  missing: $f"; }'
  done
  secs=$(( $(date +%s) - t0 )); size=$(du -sb "$RAW" | cut -f1)
  echo "download: $(ls "$RAW" | wc -l) files, $((size/1000000)) MB in ${secs}s" | tee -a "$D/logs/downloads.log"
fi

INPUT=$(printf "$RAW/%s-*.json.gz," "${days[@]}"); INPUT="${INPUT%,}"
OUT="${OUT:-$D/tables}"   # experiments write to a separate folder so they never touch the real tables
DRIVER_MEM="${DRIVER_MEM:-4g}"
echo "spark: local[$CORES], driver memory $DRIVER_MEM, label $LABEL"
spark-submit --master "local[$CORES]" --driver-memory "$DRIVER_MEM" \
  --conf spark.ui.showConsoleProgress=false "$HERE/../etl.py" \
  --input "$INPUT" --output "$OUT" --salt-file "$D/salt.txt" --label "$LABEL" \
  2> "$D/logs/$LABEL.stderr.log" | tee -a "$D/logs/run_summaries.log"

if [ "$KEEP" != "keep" ]; then
  for d in "${days[@]}"; do rm -f "$RAW/$d"-*.json.gz; done
  echo "raw files for $START..$END deleted"
fi
