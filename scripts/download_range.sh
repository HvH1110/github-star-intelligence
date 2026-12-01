#!/usr/bin/env bash
# Download GH Archive hourly files for a date range and upload them to Cloud Storage.
# Runs on the loader VM (Debian image already has gcloud). Works one day at a time,
# so the VM disk only ever holds one day (~2.5-3.5 GB).
#
# usage: download_range.sh START_DATE END_DATE GCS_DEST [PARALLEL]
#   e.g. download_range.sh 2025-03-01 2025-03-07 gs://MY_BUCKET/raw-buffer 8
# Missing hours (HTTP 404) are listed in missing_hours.txt; the run continues.
set -euo pipefail
START="$1"; END="$2"; DEST="${3%/}"; P="${4:-8}"
WORK="${TMPDIR:-/tmp}/gha-dl"
mkdir -p "$WORK"

d="$START"
while [ "$(date -d "$d" +%s)" -le "$(date -d "$END" +%s)" ]; do
  echo "[$(date -u +%H:%M:%S)] downloading $d"
  rm -rf "${WORK:?}/$d" && mkdir -p "$WORK/$d"
  seq 0 23 | xargs -P "$P" -I{} sh -c '
    f="'"$d"'-{}.json.gz"
    if ! curl -sf --retry 3 --retry-delay 5 -o "'"$WORK/$d"'/$f" "https://data.gharchive.org/$f"; then
      rm -f "'"$WORK/$d"'/$f"; echo "$f" >> missing_hours.txt; echo "  missing: $f"
    fi'
  n=$(ls "$WORK/$d" | wc -l)
  size=$(du -sh "$WORK/$d" | cut -f1)
  if [ "$n" -gt 0 ]; then
    echo "[$(date -u +%H:%M:%S)] uploading $d ($n files, $size)"
    gcloud storage cp "$WORK/$d"/*.json.gz "$DEST/" --quiet
  else
    echo "  no files for $d"
  fi
  rm -rf "${WORK:?}/$d"
  d=$(date -I -d "$d + 1 day")
done
echo "done: $START to $END -> $DEST"
