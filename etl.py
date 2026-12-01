"""
GH Archive ETL: raw hourly .json.gz  ->  rank 1-8 Parquet tables.

Reads every input file once, keeps WatchEvent / ForkEvent / PullRequestEvent,
drops declared [bot] accounts, hashes user ids with a secret salt, and writes:

  stars/            user_key, repo_id, repo_name, ts            (partitioned by date)
  forks/            user_key, repo_id, ts                       (partitioned by date)
  pr_activity/      user_key, repo_id, action, merged, ts       (partitioned by date)
  repo_meta/        repo_id, repo_name, language, topics,
                    stargazers_count, snapshot_ts               (partitioned by date)
  qa_hourly_counts/ hour, type, events  (ALL event types, before filtering)
  _runs/            one JSON line per run: rows per table, seconds, label

Re-running the same input overwrites only the dates it covers (dynamic partition overwrite).

Usage (local):
  spark-submit etl.py --input "data/2025-03-*.json.gz" --output out/tables \
                      --salt-file secret/salt.txt --label local-test
Usage (Dataproc): see gcp_setup.md
"""
import argparse
import json
import time
from datetime import datetime, timezone

from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (ArrayType, BooleanType, LongType, StringType,
                               StructField, StructType)

KEEP_TYPES = ["WatchEvent", "ForkEvent", "PullRequestEvent"]

# Only the fields we use. from_json ignores everything else, so we never
# build the huge, type-dependent payload schema.
BASE_REPO = StructType([
    StructField("id", LongType()),
    StructField("full_name", StringType()),
    StructField("language", StringType()),
    StructField("topics", ArrayType(StringType())),
    StructField("stargazers_count", LongType()),
])
EVENT_SCHEMA = StructType([
    StructField("id", StringType()),
    StructField("type", StringType()),
    StructField("created_at", StringType()),
    StructField("actor", StructType([
        StructField("id", LongType()),
        StructField("login", StringType()),
    ])),
    StructField("repo", StructType([
        StructField("id", LongType()),
        StructField("name", StringType()),
    ])),
    StructField("payload", StructType([
        StructField("action", StringType()),
        StructField("pull_request", StructType([
            StructField("merged", BooleanType()),
            StructField("base", StructType([StructField("repo", BASE_REPO)])),
        ])),
    ])),
])


def parse_args():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--input", required=True, help="file, glob or comma-separated list of .json.gz paths")
    p.add_argument("--output", required=True, help="base folder for the tables (local path or gs://...)")
    p.add_argument("--salt-file", required=True, help="text file whose first line is the secret salt")
    p.add_argument("--label", default="run", help="name stored in _runs, e.g. week1-clusterA")
    return p.parse_args()


def main():
    args = parse_args()
    spark = (SparkSession.builder.appName(f"gha-etl-{args.label}")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
             .getOrCreate())
    t0 = time.time()

    salt = spark.read.text(args.salt_file).first()[0].strip()
    if len(salt) < 16:
        raise SystemExit("salt must be at least 16 characters")

    inputs = [s.strip() for s in args.input.split(",") if s.strip()]
    raw = spark.read.text(inputs)  # .json.gz is not splittable: one task per hourly file
    n_files = raw.select(F.input_file_name()).distinct().count()

    e = raw.select(F.from_json("value", EVENT_SCHEMA).alias("e")).select("e.*")
    ev = e.select(
        "type",
        F.to_timestamp("created_at", "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("ts"),
        F.col("actor.id").alias("actor_id"),
        F.col("actor.login").alias("login"),
        F.col("repo.id").alias("repo_id"),
        F.col("repo.name").alias("repo_name"),
        F.col("payload.action").alias("action"),
        F.col("payload.pull_request.merged").alias("merged"),
        F.col("payload.pull_request.base.repo").alias("base_repo"),
    ).persist(StorageLevel.MEMORY_AND_DISK)  # parse once, reuse for every table

    out = args.output.rstrip("/")
    counts = {}

    # QA: all event types per hour, before any filter (completeness + BigQuery cross-check)
    qa = (ev.groupBy(F.date_format("ts", "yyyy-MM-dd HH").alias("hour"), "type")
            .agg(F.count(F.lit(1)).alias("events"))
            .withColumn("date", F.to_date(F.substring("hour", 1, 10))))
    qa.write.mode("overwrite").partitionBy("date").parquet(f"{out}/qa_hourly_counts")
    counts["events_total"] = ev.count()

    is_bot = F.coalesce(F.col("login").endswith("[bot]"), F.lit(False))
    kept = (ev.where(F.col("type").isin(KEEP_TYPES))
              .withColumn("is_bot", is_bot))
    counts["bot_events_dropped"] = kept.where("is_bot").count()
    kept = (kept.where(~F.col("is_bot"))
                .where(F.col("actor_id").isNotNull() & F.col("repo_id").isNotNull())
                .withColumn("user_key",
                            F.substring(F.sha2(F.concat(F.lit(salt), F.col("actor_id").cast("string")), 256), 1, 16))
                .withColumn("date", F.to_date("ts"))
                .drop("actor_id", "login", "is_bot"))  # raw id and login never leave this job

    # stars: one row per (user, repo), earliest star wins
    stars = (kept.where(F.col("type") == "WatchEvent")
                 .groupBy("user_key", "repo_id")
                 .agg(F.min("ts").alias("ts"), F.first("repo_name", ignorenulls=True).alias("repo_name"))
                 .withColumn("date", F.to_date("ts")))
    stars.write.mode("overwrite").partitionBy("date").parquet(f"{out}/stars")

    forks = (kept.where(F.col("type") == "ForkEvent")
                 .select("user_key", "repo_id", "ts", "date"))
    forks.write.mode("overwrite").partitionBy("date").parquet(f"{out}/forks")

    prs = kept.where(F.col("type") == "PullRequestEvent")
    (prs.select("user_key", "repo_id", "action", "merged", "ts", "date")
        .write.mode("overwrite").partitionBy("date").parquet(f"{out}/pr_activity"))

    # repo_meta: latest snapshot per repo seen in this batch (consumers keep the latest across batches)
    w = Window.partitionBy("repo_id").orderBy(F.col("snapshot_ts").desc())
    meta = (prs.where(F.col("base_repo.id").isNotNull())
               .select(F.col("base_repo.id").alias("repo_id"),
                       F.col("base_repo.full_name").alias("repo_name"),
                       F.col("base_repo.language").alias("language"),
                       F.col("base_repo.topics").alias("topics"),
                       F.col("base_repo.stargazers_count").alias("stargazers_count"),
                       F.col("ts").alias("snapshot_ts"))
               .withColumn("rn", F.row_number().over(w)).where("rn = 1").drop("rn")
               .withColumn("date", F.to_date("snapshot_ts")))
    meta.write.mode("overwrite").partitionBy("date").parquet(f"{out}/repo_meta")

    # rows produced by THIS run (recomputed from the cached events, cheap)
    for name, df in [("stars", stars), ("forks", forks), ("pr_activity", prs), ("repo_meta", meta)]:
        counts[name] = df.count()
    ev.unpersist()

    run = {
        "label": args.label,
        "finished_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "input": args.input,
        "input_files": n_files,
        "seconds": round(time.time() - t0, 1),
        "cores": spark.sparkContext.defaultParallelism,
        **counts,
    }
    print("RUN SUMMARY " + json.dumps(run))
    spark.createDataFrame([run]).coalesce(1).write.mode("append").json(f"{out}/_runs")
    spark.stop()


if __name__ == "__main__":
    main()
