"""Exact dataset totals from the ETL tables: events and hours per month (from qa_hourly_counts),
missing hours, and row counts of the kept tables. Writes results/dataset_summary.json.
usage: spark-submit dataset_summary.py <tables folder> <output json>"""
import json, sys
from pyspark.sql import SparkSession, functions as F
spark = (SparkSession.builder.appName("dataset-summary")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
base = sys.argv[1].rstrip("/")
qa = spark.read.parquet(f"{base}/qa_hourly_counts")
months = (qa.groupBy(F.date_format("date", "yyyy-MM").alias("month"))
            .agg(F.sum("events").alias("events"), F.countDistinct("hour").alias("hours"),
                 F.countDistinct("date").alias("days"))
            .orderBy("month").collect())
out = {"months": [], "total_events": 0, "total_hours": 0, "missing_hours": 0}
for r in months:
    expected = r["days"] * 24
    out["months"].append({"month": r["month"], "events": r["events"], "hours": r["hours"],
                          "missing_hours": expected - r["hours"]})
    out["total_events"] += r["events"]; out["total_hours"] += r["hours"]
    out["missing_hours"] += expected - r["hours"]
for t in ["stars", "forks", "pr_activity", "repo_meta"]:
    out[f"rows_{t}"] = spark.read.parquet(f"{base}/{t}").count()
top = qa.groupBy("type").agg(F.sum("events").alias("e")).orderBy(F.desc("e")).collect()
out["events_by_type"] = {r["type"]: r["e"] for r in top}
json.dump(out, open(sys.argv[2], "w"), indent=1)
print("SUMMARY", json.dumps({k: v for k, v in out.items() if k not in ("months", "events_by_type")}))
for m in out["months"]:
    print(f"  {m['month']}: {m['events']/1e6:7.1f} M events, {m['hours']} hours, missing {m['missing_hours']}")
