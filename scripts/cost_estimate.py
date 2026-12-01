"""ESTIMATE (not measured): what the pipeline would cost on a Dataproc cluster in asia-southeast1.

Throughput comes from our measured run (median weekly ETL batch on 12 cores);
prices are list prices collected 2026-12-01 (see PRICES) and must be re-checked in the
GCP pricing calculator. Writes results/csv/cost_estimate.csv.
"""
import csv
from pathlib import Path

OUT = Path(__file__).resolve().parents[1] / "results" / "csv" / "cost_estimate.csv"

# --- measured on the team PC (results/csv/etl_batches.csv, core_scaling.csv, logs) ---
EVENTS_PER_S_12C = 192_707          # median weekly batch, 12 cores
PER_VCPU = EVENTS_PER_S_12C / 12    # effective events/s per core at 12 cores
ANALYSIS_S = 9.4 + 84.2 + 145.7 + 580.9   # models (3) + graph, measured seconds
# --- prices, USD, asia-southeast1, on-demand (collected 2026-12-01) ---
PRICES = {
    "n2-standard-8_per_h": 0.4792,  # third-party listings (gcloud-compute.com, sparecores.com); verify
    "n2-standard-4_per_h": 0.4792 / 2,  # N2 is priced per vCPU + GB, so half of standard-8
    "dataproc_fee_per_vcpu_h": 0.010,   # cloud.google.com/dataproc/pricing
    "gcs_standard_per_gb_month": 0.020, # usage.ai table citing Google's rates (Nov 2026); verify
}
WORKERS, WORKER_VCPU, MASTER_VCPU = 4, 8, 4
STARTUP_H = 0.1                      # cluster create + delete, assumed

workers_vcpu = WORKERS * WORKER_VCPU
cluster_per_h = (WORKERS * PRICES["n2-standard-8_per_h"] + PRICES["n2-standard-4_per_h"]
                 + (workers_vcpu + MASTER_VCPU) * PRICES["dataproc_fee_per_vcpu_h"])

scenarios = [  # (label, events, raw gz GB, parquet GB, basis)
    ("3 months (Feb-Apr 2025)", 486_300_000, None, None, "measured events"),
    ("1 year (May 2024-Apr 2025)", 1_816_609_570, 847, 6.1, "measured events and sizes"),
    ("3 years (low)", 4_500_000_000, 2250, 16, "estimated events and sizes"),
    ("3 years (high)", 5_000_000_000, 2250, 16, "estimated events and sizes"),
]
rows = []
for label, events, raw_gb, pq_gb, basis in scenarios:
    for eff in (1.0, 0.5):          # 1.0 = scales linearly from our 12 cores; 0.5 = pessimistic
        etl_h = events / (PER_VCPU * workers_vcpu * eff) / 3600
        hours = etl_h + ANALYSIS_S / 3600 + STARTUP_H
        rows.append({
            "scenario": label, "basis": basis, "efficiency": eff,
            "cluster": f"1x n2-standard-4 + {WORKERS}x n2-standard-8",
            "cluster_usd_per_h": round(cluster_per_h, 3),
            "etl_h": round(etl_h, 2), "total_h": round(hours, 2),
            "compute_usd": round(hours * cluster_per_h, 2),
            "raw_gz_storage_usd_month": "" if raw_gb is None else round(raw_gb * PRICES["gcs_standard_per_gb_month"], 2),
            "parquet_storage_usd_month": "" if pq_gb is None else round(pq_gb * PRICES["gcs_standard_per_gb_month"], 2),
        })
OUT.parent.mkdir(parents=True, exist_ok=True)
with open(OUT, "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=rows[0].keys()); w.writeheader(); w.writerows(rows)
print(f"per-vCPU throughput {PER_VCPU:,.0f} ev/s; cluster ${cluster_per_h:.3f}/h; analysis {ANALYSIS_S/3600:.2f} h")
for r in rows: print(r)
