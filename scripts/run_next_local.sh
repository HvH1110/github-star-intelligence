#!/usr/bin/env bash
# Monday chain: learning curve, then the Cassandra serving layer. Log: ~/gha-data/logs/next.log
HERE="$(cd "$(dirname "$0")" && pwd)"; L="$HOME/gha-data/logs"
bash "$HERE/run_learning_curve_local.sh" 2>&1 | tee -a "$L/next.log"
bash "$HERE/run_serving_local.sh"        2>&1 | tee -a "$L/next.log"
echo "[$(date -u +%H:%M:%S)] CHAIN DONE (next)" | tee -a "$L/next.log"
