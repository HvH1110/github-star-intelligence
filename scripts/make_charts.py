"""Report charts (PNG) + CSV tables from the measured results in results/.
usage: python scripts/make_charts.py            (writes results/charts/*.png and results/csv/*.csv)
Only measured numbers are plotted; the one fitted line (Amdahl) is labelled as a fit."""
import csv
import json
import os
from datetime import date

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

HERE = os.path.dirname(os.path.abspath(__file__))
R = os.path.join(HERE, "..", "results")
CH, CSV = os.path.join(R, "charts"), os.path.join(R, "csv")
os.makedirs(CH, exist_ok=True); os.makedirs(CSV, exist_ok=True)

# reference palette (light): categorical slots in fixed order, text inks, recessive grid
S1, S2, S3 = "#257de0", "#f47230", "#00b894"
INK, INK2, GRID, MUTED = "#191919", "#666666", "#e6e6e6", "#b3b3b3"
METHOD_COLOR = {"popularity": S1, "item_to_item": S2, "als": S3}
METHOD_NAME = {"popularity": "Popularity", "item_to_item": "Item-item", "als": "ALS"}
PERTURBED = {"y-2024-09-04", "y-2024-09-11"}  # slowed by a concurrent download size check

plt.rcParams.update({
    "font.family": "DejaVu Sans", "font.size": 10, "text.color": INK, "axes.labelcolor": INK2,
    "axes.edgecolor": MUTED, "xtick.color": INK2, "ytick.color": INK2, "axes.grid": True,
    "grid.color": GRID, "grid.linewidth": 0.8, "axes.axisbelow": True, "axes.spines.top": False,
    "axes.spines.right": False, "axes.titlesize": 12, "axes.titleweight": "bold",
    "axes.titlelocation": "left", "figure.dpi": 100, "savefig.dpi": 200, "legend.frameon": False,
})


def save(fig, name):
    fig.tight_layout()
    fig.savefig(os.path.join(CH, name), bbox_inches="tight", facecolor="white")
    plt.close(fig)
    print("chart", name)


def write_csv(name, header, rows):
    with open(os.path.join(CSV, name), "w", newline="") as f:
        w = csv.writer(f); w.writerow(header); w.writerows(rows)
    print("csv  ", name)


def bar_ends(ax, bars):
    for b in bars:  # thin surface gap between neighbouring bars
        b.set_edgecolor("white"); b.set_linewidth(1.5)


runs = [json.loads(l) for l in open(os.path.join(R, "etl_runs.jsonl"))]
by_label = {r["label"]: r for r in runs}

# ---------- 1. core scaling (1 day, 6.0 M events) ----------
cores = [1, 2, 4, 8, 12]
secs = [by_label[f"scale-day-{c}c"]["seconds"] for c in cores]
speed = [secs[0] / s for s in secs]
# Amdahl fit: S(n) = 1 / (f + (1-f)/n); least squares over a grid of f
best = min((sum((1 / (f + (1 - f) / n) - s) ** 2 for n, s in zip(cores, speed)), f)
           for f in [i / 1000 for i in range(1, 500)])
f = best[1]
write_csv("core_scaling.csv", ["cores", "seconds", "speedup", "efficiency", "amdahl_fit_speedup"],
          [[c, s, round(sp, 2), round(sp / c, 2), round(1 / (f + (1 - f) / c), 2)]
           for c, s, sp in zip(cores, secs, speed)])
fig, ax = plt.subplots(figsize=(6.4, 4.0))
xs = list(range(1, 13))
ax.plot(xs, xs, color=MUTED, lw=1.5, ls="--", label="Ideal (linear)")
ax.plot(xs, [1 / (f + (1 - f) / n) for n in xs], color=S2, lw=2,
        label=f"Amdahl fit, serial fraction {f:.0%} (max {1 / f:.1f}x)")
ax.plot(cores, speed, color=S1, lw=2, marker="o", ms=8, mec="white", mew=2, label="Measured", zorder=3)
for c, sp, s in zip(cores, speed, secs):
    ax.annotate(f"{sp:.1f}x\n{s:.0f} s", (c, sp), textcoords="offset points", xytext=(0, -30 if c > 1 else 10),
                ha="center", fontsize=8.5, color=INK2)
ax.set(xlabel="CPU cores (Spark local mode)", ylabel="Speed-up vs 1 core", xticks=cores, ylim=(0, 12.5))
ax.set_title("Core scaling: ETL of one day (6.0 M events)")
ax.legend(loc="upper left", fontsize=9)
save(fig, "fig1_core_scaling.png")

# ---------- 2. data-size scaling (12 cores) ----------
weekly = [r for r in runs if r["label"][:2] in ("w-", "y-") and r["cores"] == 12]
pts = [("1 hour", by_label["size-hour-12c"]), ("1 day", by_label["scale-day-12c"])]
write_csv("etl_batches.csv", ["label", "input_hours", "events", "seconds", "events_per_s", "perturbed"],
          [[r["label"], r["input_files"], r["events_total"], r["seconds"],
            round(r["events_total"] / r["seconds"]), r["label"] in PERTURBED] for r in runs])
clean = [r for r in weekly if r["label"] not in PERTURBED]
med = sorted(r["events_total"] / r["seconds"] for r in clean)[len(clean) // 2]
fig, ax = plt.subplots(figsize=(6.4, 4.0))
ax.scatter([r["events_total"] / 1e6 for r in clean], [r["seconds"] for r in clean], s=36, color=S1,
           edgecolor="white", lw=1, label=f"Weekly batch ({len(clean)})", zorder=3)
ax.scatter([by_label[l]["events_total"] / 1e6 for l in sorted(PERTURBED)],
           [by_label[l]["seconds"] for l in sorted(PERTURBED)], s=40, facecolor="white", edgecolor=S2, lw=2,
           label="Weekly batch, slowed by a parallel job (excluded)", zorder=3)
ax.scatter([p[1]["events_total"] / 1e6 for p in pts], [p[1]["seconds"] for p in pts], s=60, marker="D",
           color=S3, edgecolor="white", lw=1, label="1 hour / 1 day test", zorder=3)
for name, r in pts:
    ax.annotate(f"{name}: {r['seconds']:.0f} s", (r["events_total"] / 1e6, r["seconds"]),
                textcoords="offset points", xytext=(8, -4), fontsize=8.5, color=INK2)
ax.set(xscale="log", yscale="log", xlabel="Events in the batch (millions, log scale)",
       ylabel="ETL seconds (log scale)")
from matplotlib.ticker import FuncFormatter, NullFormatter
for axis in (ax.xaxis, ax.yaxis):
    axis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}")); axis.set_minor_formatter(NullFormatter())
ax.set_yticks([10, 20, 50, 100, 200, 300]); ax.set_xticks([0.3, 1, 3, 10, 30])
h, d = by_label["size-hour-12c"], by_label["scale-day-12c"]
big = max(clean, key=lambda r: r["events_total"])
ax.set_title(f"Data-size scaling: {big['events_total'] / h['events_total']:.0f}x more events, "
             f"{big['seconds'] / h['seconds']:.0f}x more time")
ax.text(0.98, 0.04, f"Throughput: 1 hour {h['events_total'] / h['seconds'] / 1e3:.0f}k events/s, "
        f"1 day {d['events_total'] / d['seconds'] / 1e3:.0f}k,\nweekly median {med / 1e3:.0f}k "
        "(Spark start-up cost dominates small inputs)",
        transform=ax.transAxes, ha="right", fontsize=8.5, color=INK2)
ax.legend(loc="upper left", fontsize=8.5)
save(fig, "fig2_size_scaling.png")

# ---------- 3. weekly throughput over the year ----------
weekly.sort(key=lambda r: r["label"][2:])
fig, ax = plt.subplots(figsize=(8.0, 3.6))
xs = [date.fromisoformat(r["label"][2:]) for r in weekly]
eps = [r["events_total"] / r["seconds"] / 1e3 for r in weekly]
cols = [S2 if r["label"] in PERTURBED else S1 for r in weekly]
bars = ax.bar(xs, eps, width=6, color=cols); bar_ends(ax, bars)
ax.set(ylabel="Thousand events / s", ylim=(0, max(eps) * 1.15)); ax.grid(axis="x", visible=False)
ax.set_title("ETL throughput per weekly batch, May 2024 - Apr 2025 (12 cores)")
ax.text(xs[0], max(eps) * 1.07, "Orange: batches slowed by a parallel job (excluded from timing)",
        fontsize=8.5, color=INK2)
fig.autofmt_xdate()
save(fig, "fig3_weekly_throughput.png")

# ---------- 4. events per month ----------
ds = json.load(open(os.path.join(R, "dataset_summary.json")))
months = ds["months"]
write_csv("monthly_events.csv", ["month", "events", "hours", "missing_hours"],
          [[m["month"], m["events"], m["hours"], m["missing_hours"]] for m in months])
fig, ax = plt.subplots(figsize=(8.0, 3.6))
bars = ax.bar([m["month"] for m in months], [m["events"] / 1e6 for m in months], color=S1); bar_ends(ax, bars)
for bb, m in zip(bars, months):
    ax.text(bb.get_x() + bb.get_width() / 2, bb.get_height() + 2, f"{m['events'] / 1e6:.0f}", ha="center",
            fontsize=8, color=INK2)
ax.set(ylabel="Events (millions)"); ax.grid(axis="x", visible=False)
ax.set_title(f"GH Archive events per month: {ds['total_events'] / 1e9:.2f} billion in 12 months, 0 hours missing")
plt.setp(ax.get_xticklabels(), rotation=45, ha="right")
save(fig, "fig4_monthly_events.png")
write_csv("events_by_type.csv", ["type", "events"], list(ds["events_by_type"].items()))


# ---------- 5. model comparison ----------
def metrics(path, label=None):
    out = []
    for l in open(path):
        if l.startswith("METRICS "):
            m = json.loads(l[8:])
            if label is None or m.get("label") == label:
                out.append(m)
    return out


mm = [m for m in metrics(os.path.join(R, "model_metrics.jsonl")) if m["method"] != "dataset"]
keys = ["recall@10", "ndcg@10", "recall@50", "coverage@10", "head_share@10", "seconds"]
write_csv("model_comparison.csv", ["method"] + keys, [[m["method"]] + [m[k] for k in keys] for m in mm])
panels = [("recall@10", "Recall@10"), ("ndcg@10", "nDCG@10"), ("recall@50", "Recall@50"),
          ("coverage@10", "Catalogue coverage@10")]
fig, axes = plt.subplots(1, 4, figsize=(11, 3.4))
for ax, (k, title) in zip(axes, panels):
    vals = [m[k] for m in mm]
    bars = ax.bar([METHOD_NAME[m["method"]] for m in mm], vals, color=[METHOD_COLOR[m["method"]] for m in mm])
    bar_ends(ax, bars)
    for bb, v in zip(bars, vals):
        ax.text(bb.get_x() + bb.get_width() / 2, v, f"{v:.4f}" if v < 0.1 else f"{v:.3f}", ha="center",
                va="bottom", fontsize=8.5, color=INK)
    ax.set_title(title, fontsize=10.5); ax.set_ylim(0, max(vals) * 1.2)
    ax.tick_params(axis="x", labelsize=8.5); ax.grid(axis="x", visible=False)
fig.suptitle("Recommenders: train Feb-Mar 2025, test April 2025 (20,000 users)", x=0.01, ha="left",
             fontweight="bold", fontsize=12)
save(fig, "fig5_models.png")

# ---------- 6. learning curve (if run) ----------
lc_path = os.path.join(R, "learning_curve.jsonl")
if os.path.exists(lc_path):
    lc = metrics(lc_path)
    order = ["1w", "2w", "1m", "2m", "4m", "6m", "11m"]
    data = {m["label"][3:]: m for m in lc if m["method"] == "dataset"}
    windows = [w for w in order if w in data]
    rows = []
    fig, axes = plt.subplots(1, 2, figsize=(10, 3.8))
    for meth in ["popularity", "item_to_item", "als"]:
        got = {m["label"][3:]: m for m in lc if m["method"] == meth}
        ws = [w for w in windows if w in got]
        for w in ws:
            rows.append([w, data[w]["train_stars"], meth, got[w]["recall@10"], got[w]["ndcg@10"],
                         got[w]["recall@50"], got[w]["seconds"]])
        if not ws:
            continue
        x = [data[w]["train_stars"] / 1e6 for w in ws]
        for ax, k in zip(axes, ["recall@10", "recall@50"]):
            ax.plot(x, [got[w][k] for w in ws], color=METHOD_COLOR[meth], lw=2, marker="o", ms=8,
                    mec="white", mew=2, label=METHOD_NAME[meth])
            ax.annotate(METHOD_NAME[meth], (x[-1], got[ws[-1]][k]), textcoords="offset points",
                        xytext=(6, 0), va="center", fontsize=8.5, color=INK)
    for ax, k in zip(axes, ["Recall@10", "Recall@50"]):
        ax.set(xscale="log", xlabel="Training stars after filters (millions, log scale)", ylabel=k)
        ax.set_ylim(bottom=0)
        ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}"))
        ax.xaxis.set_minor_formatter(NullFormatter()); ax.set_xticks([0.3, 1, 3, 10, 30])
        for w in windows:
            ax.axvline(data[w]["train_stars"] / 1e6, color=GRID, lw=0.8, zorder=0)
        sec = ax.secondary_xaxis("top")
        sec.set_xticks([data[w]["train_stars"] / 1e6 for w in windows], windows, fontsize=8, color=INK2)
        sec.tick_params(length=0)
    # windows where a method ran out of memory (ALS on 11 months with a 5 GB driver)
    for meth in ["popularity", "item_to_item", "als"]:
        done = {m["label"][3:] for m in lc if m["method"] == meth}
        for w in [w for w in windows if w not in done]:
            rows.append([w, data[w]["train_stars"], meth, "", "", "", "out of memory"])
            for ax in axes:
                ax.scatter([data[w]["train_stars"] / 1e6], [0.002], marker="x", s=60, color=METHOD_COLOR[meth],
                           lw=2.5, zorder=3)
                ax.annotate(f"{METHOD_NAME[meth]}: out of\nmemory (5 GB)", (data[w]["train_stars"] / 1e6, 0.002),
                            textcoords="offset points", xytext=(-8, 8), ha="right", fontsize=8, color=INK2)
    axes[0].legend(loc="upper left", fontsize=8.5)
    fig.suptitle("Learning curve: same April 2025 test set, longer training history (top axis = window)",
                 x=0.01, ha="left", fontweight="bold", fontsize=12)
    save(fig, "fig6_learning_curve.png")
    write_csv("learning_curve.csv", ["window", "train_stars", "method", "recall@10", "ndcg@10", "recall@50",
                                     "seconds"], rows)
