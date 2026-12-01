#!/usr/bin/env bash
# Single-node Apache Cassandra 5.0 in WSL, no sudo, no Docker (uses the JDK 17 from setup_local_wsl.sh).
# usage: setup_cassandra_wsl.sh            install (once) and start
#        setup_cassandra_wsl.sh stop       stop the node
set -euo pipefail
T="$HOME/bigdata-tools"; source "$T/env.sh"
C="$T/cassandra"

if [ "${1:-}" = "stop" ]; then
  pkill -f CassandraDaemon && echo "cassandra stopped" || echo "cassandra was not running"; exit 0
fi

if [ ! -x "$C/bin/cassandra" ]; then
  V=$(curl -fsSL https://downloads.apache.org/cassandra/ | grep -oE 'href="5\.0\.[0-9]+/"' | grep -oE '5\.0\.[0-9]+' | sort -V | tail -1)
  echo "[cassandra] downloading $V"
  curl -fsSL -o "$T/cassandra.tar.gz" "https://downloads.apache.org/cassandra/$V/apache-cassandra-$V-bin.tar.gz"
  mkdir -p "$C" && tar xzf "$T/cassandra.tar.gz" -C "$C" --strip-components=1 && rm "$T/cassandra.tar.gz"
fi

if pgrep -f CassandraDaemon >/dev/null; then echo "[cassandra] already running"; else
  # small heap: Spark needs most of the 8 GB WSL memory
  # setsid + foreground mode: the node keeps running after this terminal / wsl.exe session closes
  MAX_HEAP_SIZE=1G HEAP_NEWSIZE=256M setsid nohup "$C/bin/cassandra" -f -R > "$C/startup.log" 2>&1 < /dev/null &
  echo -n "[cassandra] starting"
  for i in $(seq 1 60); do
    if "$C/bin/nodetool" status 2>/dev/null | grep -q '^UN'; then echo " - up"; break; fi
    echo -n "."; sleep 3
  done
fi
"$C/bin/nodetool" status | grep -E '^(UN|DN)' || { echo "not up, see $C/logs/system.log"; exit 1; }
