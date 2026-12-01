"""
Big Data justification, measured: how far does a single-machine pandas workflow get?

For 1, 2, 3 ... hourly files (until peak memory passes --stop-gb) it loads the raw JSON
with pandas in a fresh process and records peak memory (RSS) and load time. It also
measures single-thread gzip+JSON parse throughput. A straight-line fit of memory per
event is then extrapolated to 1 day, 1 month and 3 months and compared with the RAM
of this machine. Extrapolations are printed as ESTIMATES, separate from measurements.

usage: python single_machine_baseline.py --files f1.json.gz f2.json.gz ... --out baseline.json
       [--events-3m 530000000] [--ram-gb 8]
"""
import argparse
import gzip
import json
import resource
import subprocess
import sys
import time

CHILD = r"""
import sys, time, resource, pandas as pd
t = time.time()
dfs = [pd.read_json(f, lines=True, compression='gzip') for f in sys.argv[1:]]
df = pd.concat(dfs, ignore_index=True)
secs = time.time() - t
peak_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
print(len(df), round(secs, 1), peak_kb, int(df.memory_usage(deep=True).sum()))
"""


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--files", nargs="+", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--stop-gb", type=float, default=3.0, help="stop adding files once peak RSS passes this")
    p.add_argument("--ram-gb", type=float, default=8.0, help="RAM available to this machine (WSL)")
    p.add_argument("--events-day", type=float, default=6.0e6, help="events in one day (measured: 12 Mar 2025)")
    p.add_argument("--events-month", type=float, default=1.78e8, help="events in March 2025 (estimated)")
    p.add_argument("--events-3m", type=float, default=5.3e8, help="events Feb-Apr 2025 (estimated)")
    a = p.parse_args()

    rows = []
    for n in range(1, len(a.files) + 1):
        r = subprocess.run([sys.executable, "-c", CHILD, *a.files[:n]], capture_output=True, text=True)
        if r.returncode != 0:
            rows.append({"files": n, "error": r.stderr.strip().splitlines()[-1] if r.stderr else "killed"})
            print("pandas failed at", n, "files:", rows[-1]["error"])
            break
        ev, secs, peak_kb, df_bytes = r.stdout.split()
        row = {"files": n, "events": int(ev), "load_seconds": float(secs),
               "peak_rss_gb": round(int(peak_kb) / 1e6, 3), "dataframe_gb": round(int(df_bytes) / 1e9, 3)}
        rows.append(row)
        print("MEASURED", json.dumps(row), flush=True)
        if row["peak_rss_gb"] > a.stop_gb:
            break

    # single-thread decompress + JSON parse throughput (no pandas), first file
    t = time.time(); nbytes = 0; nev = 0
    with gzip.open(a.files[0], "rb") as f:
        for line in f:
            nbytes += len(line); nev += 1; json.loads(line)
    secs = time.time() - t
    tput = {"raw_mb_per_s_single_thread": round(nbytes / 1e6 / secs, 1),
            "events_per_s_single_thread": round(nev / secs)}
    print("MEASURED", json.dumps(tput))

    ok = [r for r in rows if "events" in r]
    est = {}
    if len(ok) >= 2:
        # least-squares line: peak memory = a + b * events
        xs = [r["events"] for r in ok]; ys = [r["peak_rss_gb"] for r in ok]
        mx, my = sum(xs) / len(xs), sum(ys) / len(ys)
        b = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / sum((x - mx) ** 2 for x in xs)
        a0 = my - b * mx
        for name, ev in [("1 day", a.events_day), ("1 month", a.events_month), ("3 months", a.events_3m)]:
            gb = a0 + b * ev
            est[name] = {"pandas_peak_memory_gb": round(gb, 1), "x_ram": round(gb / a.ram_gb, 1),
                         "single_thread_parse_hours": round(ev / tput["events_per_s_single_thread"] / 3600, 1)}
        est["gb_per_million_events"] = round(b * 1e6, 3)
        print("ESTIMATE", json.dumps(est))
    json.dump({"measured": rows, "throughput": tput, "estimate": est, "ram_gb": a.ram_gb},
              open(a.out, "w"), indent=1)


if __name__ == "__main__":
    main()
