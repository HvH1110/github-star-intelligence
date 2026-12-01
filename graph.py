"""
PageRank + TrustRank on the user-repo star graph, and spam mass to rank suspected fake-star repos.

Graph: every star is an edge user -> repo and repo -> user (a random walk alternates between
people and the repos they star). A step from a node goes to one of its neighbours at random.
  PageRank  teleports to any node uniformly
  TrustRank teleports only to trusted seed repos (repos of well-known organisations)
Both run together in one power iteration (two rank columns over the same edges).
  spam mass = (PageRank - TrustRank) / PageRank   (Gyongyi et al., VLDB 2006; course Part 7)
A repo with many stars (high PageRank) whose stargazers are not connected to the trusted part
of GitHub (low TrustRank) gets a high spam mass.

Outputs in --out:
  repo_scores/     repo_id, repo_name, stars, forks, merged_prs, pagerank, trustrank, spam_mass,
                   burst_share, low_degree_share
  suspects_csv/    top --top repos by spam mass with >= --min-stars stars (for the manual audit)
  graph_metrics/   nodes, edges, seeds, per-iteration L1 change, seconds

usage: spark-submit graph.py --tables ~/gha-data/tables --out ~/gha-data/graph
"""
import argparse
import json
import time

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

DEFAULT_SEED_ORGS = ("apache,microsoft,google,googleapis,facebook,facebookresearch,meta-llama,pytorch,"
                     "tensorflow,kubernetes,python,rust-lang,golang,nodejs,mozilla,openai,huggingface,"
                     "aws,awslabs,docker,elastic,grafana,hashicorp,vercel,vuejs,angular,dotnet,"
                     "jetbrains,github,netflix,spotify,cloudflare,nvidia,ray-project,langchain-ai")


def parse_args():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--tables", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--start", default=None, help="optional first day, e.g. 2025-02-01")
    p.add_argument("--end", default=None, help="optional last day (exclusive)")
    p.add_argument("--beta", type=float, default=0.85, help="probability of following an edge")
    p.add_argument("--iters", type=int, default=30)
    p.add_argument("--seed-orgs", default=DEFAULT_SEED_ORGS)
    p.add_argument("--seed-min-stars", type=int, default=20, help="a seed repo needs this many stars")
    p.add_argument("--min-stars", type=int, default=50, help="only rank repos with this many stars")
    p.add_argument("--top", type=int, default=100)
    p.add_argument("--shuffle-partitions", type=int, default=48)
    p.add_argument("--label", default="graph")
    return p.parse_args()


def main():
    a = parse_args()
    spark = (SparkSession.builder.appName(f"gha-{a.label}")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", a.shuffle_partitions)
             .getOrCreate())
    out = a.out.rstrip("/")
    t0 = time.time()

    stars = spark.read.parquet(f"{a.tables}/stars")
    if a.start:
        stars = stars.where(F.col("ts") >= F.lit(a.start).cast("timestamp"))
    if a.end:
        stars = stars.where(F.col("ts") < F.lit(a.end).cast("timestamp"))
    stars = (stars.groupBy("user_key", "repo_id")
             .agg(F.min("ts").alias("ts"), F.first("repo_name", ignorenulls=True).alias("repo_name"))
             .persist(StorageLevel.MEMORY_AND_DISK))

    # node ids: repos keep their positive GitHub id, users get a negative id from a 64-bit hash
    user_node = -(F.abs(F.xxhash64("user_key")) + 1)
    e = stars.select(user_node.alias("u"), F.col("repo_id").alias("r"))
    deg_u = e.groupBy("u").agg(F.count(F.lit(1)).alias("d"))
    deg_r = e.groupBy("r").agg(F.count(F.lit(1)).alias("d"))
    edges = (e.join(deg_u, "u").select(F.col("u").alias("src"), F.col("r").alias("dst"), (1.0 / F.col("d")).alias("w"))
             .unionByName(e.join(deg_r, "r").select(F.col("r").alias("src"), F.col("u").alias("dst"),
                                                    (1.0 / F.col("d")).alias("w")))
             .repartition(a.shuffle_partitions, "src")
             .persist(StorageLevel.MEMORY_AND_DISK))

    repo_info = stars.groupBy("repo_id").agg(F.count(F.lit(1)).alias("stars"),
                                             F.first("repo_name", ignorenulls=True).alias("repo_name"))
    orgs = [o.strip().lower() for o in a.seed_orgs.split(",") if o.strip()]
    seeds = (repo_info.where(F.lower(F.split("repo_name", "/").getItem(0)).isin(orgs))
             .where(F.col("stars") >= a.seed_min_stars).select(F.col("repo_id").alias("node")))
    n_seeds = seeds.count()
    if n_seeds == 0:
        raise SystemExit("no seed repos found: check --seed-orgs / --seed-min-stars")

    nodes = (deg_u.select(F.col("u").alias("node")).unionByName(deg_r.select(F.col("r").alias("node")))
             .join(seeds.withColumn("t", F.lit(1.0 / n_seeds)), "node", "left").fillna(0.0, ["t"])
             .persist(StorageLevel.MEMORY_AND_DISK))
    n_nodes = nodes.count()
    n_edges = edges.count()
    b = a.beta
    ranks = nodes.select("node", F.lit(1.0 / n_nodes).alias("pr"), F.col("t").alias("tr"), "t").localCheckpoint()

    changes = []
    for i in range(a.iters):
        contrib = (edges.join(ranks.select(F.col("node").alias("src"), "pr", "tr"), "src")
                   .groupBy(F.col("dst").alias("node"))
                   .agg(F.sum(F.col("pr") * F.col("w")).alias("cpr"), F.sum(F.col("tr") * F.col("w")).alias("ctr")))
        new = (nodes.join(contrib, "node", "left").fillna(0.0, ["cpr", "ctr"])
               .select("node",
                       (b * F.col("cpr") + (1 - b) / n_nodes).alias("pr"),
                       (b * F.col("ctr") + (1 - b) * F.col("t")).alias("tr"), "t")
               .localCheckpoint())
        d = (new.alias("n").join(ranks.alias("o"), "node")
             .agg(F.sum(F.abs(F.col("n.pr") - F.col("o.pr"))).alias("dpr"),
                  F.sum(F.abs(F.col("n.tr") - F.col("o.tr"))).alias("dtr")).first())
        changes.append({"iter": i + 1, "l1_pr": d["dpr"], "l1_tr": d["dtr"]})
        print(f"iter {i + 1}: L1 change PageRank {d['dpr']:.2e}, TrustRank {d['dtr']:.2e}", flush=True)
        ranks = new

    # ---- per-repo features for the audit ----
    forks = spark.read.parquet(f"{a.tables}/forks").groupBy("repo_id").agg(F.count(F.lit(1)).alias("forks"))
    merged = (spark.read.parquet(f"{a.tables}/pr_activity").where(F.col("merged") == True)
              .groupBy("repo_id").agg(F.count(F.lit(1)).alias("merged_prs")))
    hourly = stars.groupBy("repo_id", F.date_trunc("hour", "ts").alias("h")).agg(F.count(F.lit(1)).alias("c"))
    burst = hourly.groupBy("repo_id").agg(F.max("c").alias("max_hour"))
    # share of a repo's stargazers who starred at most 2 repos in the whole window
    ud = stars.groupBy("user_key").agg(F.count(F.lit(1)).alias("ud"))
    low = (stars.join(ud, "user_key").groupBy("repo_id")
           .agg(F.avg(F.when(F.col("ud") <= 2, 1.0).otherwise(0.0)).alias("low_degree_share")))
    scores = (repo_info.join(ranks.select(F.col("node").alias("repo_id"), "pr", "tr"), "repo_id")
              .join(forks, "repo_id", "left").join(merged, "repo_id", "left").join(burst, "repo_id", "left")
              .join(low, "repo_id", "left").fillna(0, ["forks", "merged_prs"])
              .withColumn("spam_mass", (F.col("pr") - F.col("tr")) / F.col("pr"))
              .withColumn("burst_share", F.col("max_hour") / F.col("stars"))
              .withColumnRenamed("pr", "pagerank").withColumnRenamed("tr", "trustrank")
              .drop("max_hour"))
    scores.write.mode("overwrite").parquet(f"{out}/repo_scores")
    scores = spark.read.parquet(f"{out}/repo_scores")
    (scores.where(F.col("stars") >= a.min_stars)
     .orderBy(F.desc("spam_mass"), F.desc("stars")).limit(a.top)
     .withColumn("url", F.concat(F.lit("https://github.com/"), F.col("repo_name")))
     .coalesce(1).write.mode("overwrite").option("header", True).csv(f"{out}/suspects_csv"))

    m = {"label": a.label, "nodes": n_nodes, "edges": n_edges, "seed_repos": n_seeds, "beta": b,
         "iters": a.iters, "final_l1_pr": changes[-1]["l1_pr"], "final_l1_tr": changes[-1]["l1_tr"],
         "seconds": round(time.time() - t0, 1), "changes": changes}
    print("GRAPH " + json.dumps({k: v for k, v in m.items() if k != "changes"}))
    spark.createDataFrame([{"json": json.dumps(m)}]).coalesce(1).write.mode("append").text(f"{out}/graph_metrics")
    spark.stop()


if __name__ == "__main__":
    main()
