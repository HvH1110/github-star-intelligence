"""Turn results/audit/audit_top20.json into a one-line-per-repo verdict table (CSV)."""
import csv, json
from pathlib import Path
R = Path(__file__).resolve().parents[1] / "results" / "audit"
d = json.load(open(R / "audit_top20.json", encoding="utf-8"))
rows = []
for r in d["repos"]:
    if r["status"] == "gone":
        why = ("repo and owner account both gone" if not r["owner_exists"]
               else "repo deleted or hidden; owner account still exists")
        verdict = "likely fake"
    else:
        kept = r["stars_now"] / r["stars_feb_apr"]
        if kept < 0.7:
            why = f"live, but only {r['stars_now']} stars today vs {r['stars_feb_apr']} gained in Feb–Apr 2025 (stars removed)"
            verdict = "likely fake"
        else:
            why = (f"live, maintained since {r['created'][:4]}, {r['stars_now']} stars today; "
                   f"all Feb–Apr stargazers starred ≤ 2 repos" if r["low_degree_share"] >= 0.99
                   else f"live, {r['stars_now']} stars today")
            verdict = "undetermined"
    rows.append({"rank": r["rank"], "repo": r["repo"], "stars_feb_apr": r["stars_feb_apr"],
                 "stars_now": r.get("stars_now", ""), "status_now": r["status"],
                 "low_degree_share": round(r["low_degree_share"], 2), "burst_share": round(r["burst_share"], 2),
                 "verdict": verdict, "why": why})
with open(R / "audit_top20.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.DictWriter(f, fieldnames=rows[0].keys()); w.writeheader(); w.writerows(rows)
from collections import Counter
print("checked_at", d["checked_at"], Counter(r["verdict"] for r in rows))
for r in rows: print(r["rank"], r["repo"], r["verdict"], "|", r["why"])
