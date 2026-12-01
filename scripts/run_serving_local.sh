#!/usr/bin/env bash
# Serving layer: start Cassandra, load the final model + graph outputs, measure read latency.
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"; P="$HERE/.."
D="$HOME/gha-data"; L="$D/logs"; R="$D/results"; mkdir -p "$R"
source "$HOME/bigdata-tools/env.sh"
stamp() { date -u +%H:%M:%S; }
echo "[$(stamp)] SERVING 1/3 cassandra setup"
bash "$HERE/setup_cassandra_wsl.sh" || { echo "[$(stamp)] SERVING FAILED: cassandra did not start"; exit 1; }
echo "[$(stamp)] SERVING 2/3 load"
spark-submit --master 'local[8]' --driver-memory 3g --conf spark.ui.showConsoleProgress=false \
  --packages com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 "$P/load_cassandra.py" \
  --tables "$D/tables" --models "$D/models" --graph "$D/graph" \
  2> "$L/load_cassandra.stderr.log" | grep -E 'LOADED|LOAD SUMMARY' | tee "$R/cassandra_load.txt"
echo "[$(stamp)] SERVING 3/3 latency bench"
python "$P/query_demo.py" bench 2000 2> "$L/bench.stderr.log" | tee "$R/cassandra_bench.txt"
echo "[$(stamp)] SERVING DONE"
