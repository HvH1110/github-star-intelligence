#!/usr/bin/env bash
# Overnight chain, in order (each step logs where live_status.sh can see it):
#   1. repair failed downloads so the training data is complete     -> analysis.log
#   2. final models + PageRank/TrustRank on Feb-Apr 2025              -> analysis.log
#   3. year extension May 2024 - Jan 2025 in weekly batches           -> year.log
#   4. repair any downloads that failed during step 3                 -> year.log
HERE="$(cd "$(dirname "$0")" && pwd)"; L="$HOME/gha-data/logs"
bash "$HERE/fix_missing_local.sh"                   2>&1 | tee -a "$L/analysis.log"
bash "$HERE/run_models_graph_local.sh"              2>&1 | tee -a "$L/analysis.log"
bash "$HERE/run_range_local.sh" 2024-05-01 2025-01-31 y 2>&1 | tee -a "$L/year.log"
bash "$HERE/fix_missing_local.sh"                   2>&1 | tee -a "$L/year.log"
echo "[$(date -u +%H:%M:%S)] CHAIN DONE" | tee -a "$L/year.log"
