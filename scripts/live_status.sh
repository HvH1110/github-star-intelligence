#!/usr/bin/env bash
# Live feed of pipeline events: one short line per finished batch / model / job, plus failures.
# usage: live_status.sh      (Ctrl-C to stop)
L="$HOME/gha-data/logs"
touch "$L/run_summaries.log" "$L/analysis.log" "$L/year.log" "$L/master.log" "$L/next.log"
tail -n0 -F "$L/run_summaries.log" "$L/analysis.log" "$L/year.log" "$L/master.log" "$L/next.log" \
            "$L/models.stderr.log" "$L/graph.stderr.log" 2>/dev/null |
python3 -u <(cat <<'EOF'
import sys, json, re, os
LOG = os.path.expanduser("~/gha-data/logs/run_summaries.log")
TOTAL = {"w-": 13, "y-": 40}
current = ""
def finished(prefix):
    labels = set()
    for l in open(LOG):
        m = re.search(r'"label": "([^"]+)"', l)
        if m and m.group(1).startswith(prefix):
            labels.add(m.group(1))
    return len(labels)
for line in iter(sys.stdin.readline, ""):
    line = line.strip()
    h = re.match(r"==> (.*) <==", line)
    if h:
        current = os.path.basename(h.group(1)); continue
    out = None
    if line.startswith("RUN SUMMARY"):
        if current != "run_summaries.log":
            continue  # the same line is also copied into master.log / year.log
        r = json.loads(line[len("RUN SUMMARY "):])
        lab = r["label"]; pre = lab[:2]
        prog = f"  ({finished(pre)}/{TOTAL[pre]} batches)" if pre in TOTAL else ""
        out = f"ETL {lab}: {r['events_total']/1e6:.1f} M events, {r['stars']:,} stars in {r['seconds']:.0f} s{prog}"
    elif line.startswith("METRICS"):
        m = json.loads(line[len("METRICS "):])
        if m.get("method") == "dataset":
            out = (f"MODELS {m.get('label','')} data: {m['train_stars']:,} training stars, {m['train_users']:,} users, "
                   f"{m['train_repos']:,} repos, {m['test_users']:,} test users")
        else:
            out = (f"MODEL {m.get('label','')} {m['method']}: recall@10 {m.get('recall@10')}, ndcg@10 {m.get('ndcg@10')}, "
                   f"recall@50 {m.get('recall@50')}, {m['seconds']:.0f} s")
    elif line.startswith("GRAPH"):
        g = json.loads(line[len("GRAPH "):])
        out = (f"GRAPH done: {g['nodes']:,} nodes, {g['edges']:,} edges, {g['seed_repos']} seed repos, "
               f"final L1 change {g['final_l1_pr']:.1e}, {g['seconds']:.0f} s")
    elif re.match(r"iter (1|10|20|30):", line):
        out = "GRAPH " + line
    elif line.startswith(("LOADED", "similar_repos", "user_recs")) or re.search(r"\] (LC |SERVING)", line):
        if current != "next.log":
            continue
        out = line[:220]
    elif line.startswith(("MEASURED", "ESTIMATE")):
        out = "BASELINE " + line
    elif re.search(r"ALL DONE|ANALYSIS DONE|RANGE DONE|CHAIN DONE|LC DONE|FAILED|FIX|pandas failed|did not finish|missing: |"
                   r"\] [123]/3 |OutOfMemoryError|Traceback| ERROR ", line):
        out = line[:220]
    if out:
        print(out, flush=True)
EOF
)
