"""
Serving demo + read-latency measurement against Cassandra (use it live in the presentation).
Every query reads exactly one partition.

  python query_demo.py similar <owner/repo>     repos like this one
  python query_demo.py user <user_key>          recommendations for one (hashed) user
  python query_demo.py popular                  popularity baseline
  python query_demo.py suspects                 top spam-mass repos
  python query_demo.py bench [N]                N random single-partition reads per table: p50/p95/p99 ms
"""
import random
import statistics
import sys
import time

from cassandra.cluster import Cluster

session = Cluster(["127.0.0.1"]).connect("gha")


def repo_id_of(name):
    r = session.execute("SELECT repo_id FROM repo_by_name WHERE repo_name=%s", [name]).one()
    if not r:
        sys.exit(f"{name} not found (names are case-sensitive, e.g. pytorch/pytorch)")
    return r.repo_id


def bench(n):
    def timed(q, keys):
        session.execute(q, [keys[0]])  # warm-up
        ms = []
        for k in keys:
            t = time.perf_counter(); list(session.execute(q, [k])); ms.append((time.perf_counter() - t) * 1000)
        ms.sort()
        return {"reads": len(ms), "p50_ms": round(statistics.median(ms), 2),
                "p95_ms": round(ms[int(0.95 * (len(ms) - 1))], 2), "p99_ms": round(ms[int(0.99 * (len(ms) - 1))], 2)}
    repos = [r.repo_id for r in session.execute("SELECT DISTINCT repo_id FROM similar_repos LIMIT 20000")]
    users = [r.user_key for r in session.execute("SELECT DISTINCT user_key FROM user_recs LIMIT 20000")]
    random.seed(42)
    print("similar_repos", timed("SELECT neighbor_name, sim FROM similar_repos WHERE repo_id=%s LIMIT 10",
                                 random.sample(repos, min(n, len(repos)))))
    print("user_recs    ", timed("SELECT repo_name, score FROM user_recs WHERE user_key=%s LIMIT 10",
                                 random.sample(users, min(n, len(users)))))


cmd = sys.argv[1] if len(sys.argv) > 1 else "bench"
if cmd == "similar":
    rid = repo_id_of(sys.argv[2])
    print(f"Repos similar to {sys.argv[2]}:")
    for r in session.execute("SELECT rank, neighbor_name, sim FROM similar_repos WHERE repo_id=%s LIMIT 10", [rid]):
        print(f"  {r.rank:2d}. {r.neighbor_name or '?':50s} cosine {r.sim:.3f}")
elif cmd == "user":
    for r in session.execute("SELECT rank, repo_name, score FROM user_recs WHERE user_key=%s LIMIT 10", [sys.argv[2]]):
        print(f"  {r.rank:2d}. {r.repo_name or '?':50s} score {r.score:.3f}")
elif cmd == "popular":
    for r in session.execute("SELECT rank, repo_name, stars FROM popular WHERE bucket='all' LIMIT 10"):
        print(f"  {r.rank:2d}. {r.repo_name or '?':50s} {r.stars:,} stars")
elif cmd == "suspects":
    for r in session.execute("SELECT rank, repo_name, stars, forks, spam_mass, burst_share, low_degree_share "
                             "FROM suspects WHERE bucket='top' LIMIT 20"):
        print(f"  {r.rank:2d}. {r.repo_name or '?':45s} stars {r.stars:6d} forks {r.forks:5d} "
              f"mass {r.spam_mass:.3f} burst {r.burst_share:.2f} one-off stargazers {r.low_degree_share:.0%}")
else:
    bench(int(sys.argv[2]) if len(sys.argv) > 2 else 1000)
