#!/usr/bin/env bash
# Year extension only: May 2024 - Jan 2025 in weekly batches, then repair failed downloads.
# ETL uses 5 GB (4 GB ran out of memory on the week of 1 May 2024; 5 GB ran all 2025 weeks fine).
HERE="$(cd "$(dirname "$0")" && pwd)"; L="$HOME/gha-data/logs"
export DRIVER_MEM=5g
bash "$HERE/run_range_local.sh" 2024-05-01 2025-01-31 y 2>&1 | tee -a "$L/year.log"
bash "$HERE/fix_missing_local.sh"                         2>&1 | tee -a "$L/year.log"
echo "[$(date -u +%H:%M:%S)] CHAIN DONE (year)" | tee -a "$L/year.log"
