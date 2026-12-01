"""Audit the top-20 suspected fake-star repos against the live GitHub API.

For each repo: does it still exist, current stars, description, owner account age,
and a sample of up to 30 current stargazers (account age, followers, public repos).
Writes results/audit/audit_top20.json and prints a summary.
Uses the logged-in GitHub CLI (`gh api`).
"""
import csv, json, subprocess, sys, datetime as dt
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1] / "results"
N, SAMPLE = 20, 30

def gh(path):
    r = subprocess.run(["gh", "api", "-H", "Accept: application/vnd.github+json", path],
                       capture_output=True, text=True, encoding="utf-8")
    if r.returncode != 0:
        msg = (r.stdout or r.stderr).strip()
        return {"_error": msg[:200]}
    return json.loads(r.stdout)

def age_days(ts, ref):
    return (ref - dt.datetime.fromisoformat(ts.replace("Z", "+00:00"))).days

now = dt.datetime.now(dt.timezone.utc)
rows = list(csv.DictReader(open(ROOT / "suspects_top100.csv", encoding="utf-8")))[:N]
out = []
for i, r in enumerate(rows, 1):
    name = r["repo_name"]
    rec = {"rank": i, "repo": name, "stars_feb_apr": int(r["stars"]),
           "spam_mass": float(r["spam_mass"]), "burst_share": float(r["burst_share"]),
           "low_degree_share": float(r["low_degree_share"]), "merged_prs": int(r["merged_prs"])}
    repo = gh(f"repositories/{r['repo_id']}")
    if "_error" in repo:
        rec["status"] = "gone"; rec["api"] = repo["_error"]
        owner = gh(f"users/{name.split('/')[0]}")
        rec["owner_exists"] = "_error" not in owner
        out.append(rec); print(i, name, "GONE", repo["_error"][:80]); continue
    rec.update(status="live", full_name_now=repo["full_name"], stars_now=repo["stargazers_count"],
               forks_now=repo["forks_count"], description=(repo.get("description") or "")[:160],
               created=repo["created_at"], pushed=repo["pushed_at"], archived=repo["archived"])
    owner = gh(f"users/{repo['owner']['login']}")
    if "_error" not in owner:
        rec.update(owner_type=owner["type"], owner_created=owner["created_at"],
                   owner_followers=owner["followers"], owner_public_repos=owner["public_repos"])
    sg = gh(f"repos/{repo['full_name']}/stargazers?per_page={SAMPLE}")
    users = []
    if isinstance(sg, list):
        for u in sg[:SAMPLE]:
            d = gh(f"users/{u['login']}")
            if "_error" in d: continue
            users.append({"age_days": age_days(d["created_at"], now), "followers": d["followers"],
                          "public_repos": d["public_repos"], "created": d["created_at"][:10]})
    if users:
        n = len(users)
        created = sorted(u["created"] for u in users)
        rec["sample"] = {
            "n": n,
            "zero_followers": sum(u["followers"] == 0 for u in users),
            "le1_public_repo": sum(u["public_repos"] <= 1 for u in users),
            "created_same_month_max": max(sum(c[:7] == m for c in created) for m in {c[:7] for c in created}),
            "median_age_days": sorted(u["age_days"] for u in users)[n // 2],
        }
    out.append(rec)
    print(i, name, "live", rec.get("stars_now"), rec.get("sample"))

(ROOT / "audit").mkdir(exist_ok=True)
json.dump({"checked_at": now.isoformat(timespec="seconds"), "repos": out},
          open(ROOT / "audit" / "audit_top20.json", "w", encoding="utf-8"), indent=1)
