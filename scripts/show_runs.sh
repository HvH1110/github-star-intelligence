#!/usr/bin/env bash
# Print one line per finished ETL run: label, seconds, cores, events, stars.
# usage: show_runs.sh [wait-pattern]
#   with a pattern, first waits until it appears in master.log (or the pipeline stops)
D="$HOME/gha-data/logs"
if [ -n "${1:-}" ]; then
  until grep -qE "$1|FAILED|ALL DONE" "$D/master.log" || ! pgrep -f run_all_local.sh >/dev/null; do sleep 15; done
fi
grep 'RUN SUMMARY' "$D/run_summaries.log" | sed 's/^RUN SUMMARY //' | python3 <(cat <<'EOF'
import sys, json
for line in sys.stdin:
    r = json.loads(line)
    print(f"{r['label']:16s} {r['seconds']:7.1f} s  cores={r['cores']:<3} files={r['input_files']:<4} "
          f"events={r['events_total']:>11,}  stars={r['stars']:>9,}")
EOF
)
echo "--- last log lines:"; grep -vE '^\s*$' "$D/master.log" | grep -v 'RUN SUMMARY' | tail -2
