"""
Recommenders + offline evaluation on the ETL tables.

Split by time: stars before --split are training, stars from --split on are the test set
("which repos will this user star next?"). Methods:
  pop  popularity baseline (most-starred repos in training, same list for everyone)
  i2i  item-to-item cosine over co-stars (Amazon style), top-50 neighbours per repo
  als  implicit-feedback matrix factorisation (Spark MLlib ALS); a star and a fork each add 1

Metrics per method: Recall@K, nDCG@K (K = --k and --kmax), catalogue coverage, share of
recommendations from the popular head (top 1% of repos), wall-clock seconds.

Outputs in --out:
  metrics/        one JSON line per method (+ dataset stats)
  i2i_neighbors/  repo_id, neighbor_id, sim, rank          (for the serving store)
  als_recs/       user_key, repo_id, score, rank           (test users, for the demo)
  popular/        repo_id, repo_name, stars, rank

usage: spark-submit models.py --tables ~/gha-data/tables --out ~/gha-data/models --split 2025-04-01
"""
import argparse
import json
import time

from pyspark.ml.recommendation import ALS
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


def parse_args():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--tables", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--split", required=True, help="first day of the test period, e.g. 2025-04-01")
    p.add_argument("--end", default=None, help="optional last day (exclusive) of the test period")
    p.add_argument("--start", default="2025-02-01",
                   help="first day of the training period (keeps other data in the tables, e.g. 2024, out)")
    p.add_argument("--ref-start", default=None,
                   help="learning curve: choose test users/repos from [ref-start, split) instead of the training "
                        "window, and date each star by its first star in the whole table, so every training "
                        "window is scored on exactly the same test set")
    p.add_argument("--stars-cache", default=None,
                   help="with --ref-start: folder for the de-duplicated stars table (written once, then reused)")
    p.add_argument("--methods", default="pop,i2i,als")
    p.add_argument("--min-user", type=int, default=5, help="min training stars per user")
    p.add_argument("--min-repo", type=int, default=5, help="min training stars per repo")
    p.add_argument("--k", type=int, default=10)
    p.add_argument("--kmax", type=int, default=50)
    p.add_argument("--max-test-users", type=int, default=20000)
    p.add_argument("--pair-cap", type=int, default=50, help="item-to-item: use each user's N most recent stars")
    p.add_argument("--min-co", type=int, default=2, help="item-to-item: min co-star count for a pair")
    p.add_argument("--als-rank", type=int, default=32)
    p.add_argument("--als-iter", type=int, default=10)
    p.add_argument("--als-reg", type=float, default=0.1)
    p.add_argument("--als-alpha", type=float, default=10.0)
    p.add_argument("--shuffle-partitions", type=int, default=48)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--label", default="models")
    return p.parse_args()


def main():
    a = parse_args()
    spark = (SparkSession.builder.appName(f"gha-{a.label}")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", a.shuffle_partitions)
             .getOrCreate())
    spark.sparkContext.setCheckpointDir(f"{a.out}/_checkpoints")
    out = a.out.rstrip("/")
    results = []

    def record(d):
        d = {"label": a.label, **d}
        print("METRICS " + json.dumps(d))
        results.append(d)

    # ---------- data ----------
    t0 = time.time()
    start = F.lit(a.start).cast("timestamp")
    raw_stars = spark.read.parquet(f"{a.tables}/stars")
    if not a.ref_start:
        raw_stars = raw_stars.where(F.col("ts") >= start)
    stars = (raw_stars.groupBy("user_key", "repo_id")  # same star can sit in two weekly batches
             .agg(F.min("ts").alias("ts"), F.first("repo_name", ignorenulls=True).alias("repo_name")))
    if a.stars_cache:  # de-duplicate the whole table once, reuse it across learning-curve runs
        import os
        if not os.path.exists(f"{a.stars_cache}/_SUCCESS"):
            stars.write.mode("overwrite").parquet(a.stars_cache)
        stars = spark.read.parquet(a.stars_cache)
    split = F.lit(a.split).cast("timestamp")
    train_all = stars.where((F.col("ts") >= start) & (F.col("ts") < split))
    test_all = stars.where(F.col("ts") >= split)
    if a.end:
        test_all = test_all.where(F.col("ts") < F.lit(a.end).cast("timestamp"))

    repo_ok = train_all.groupBy("repo_id").count().where(F.col("count") >= a.min_repo).select("repo_id")
    train1 = train_all.join(repo_ok, "repo_id", "left_semi")
    user_ok = train1.groupBy("user_key").count().where(F.col("count") >= a.min_user).select("user_key")
    train = train1.join(user_ok, "user_key", "left_semi").cache()
    items = train.select("repo_id").distinct().cache()

    if a.ref_start:
        # fixed test set: users / repos that pass the filters in the reference window
        ref = stars.where((F.col("ts") >= F.lit(a.ref_start).cast("timestamp")) & (F.col("ts") < split))
        ref1 = ref.join(ref.groupBy("repo_id").count().where(F.col("count") >= a.min_repo)
                        .select("repo_id"), "repo_id", "left_semi")
        test_user_ok = (ref1.groupBy("user_key").count().where(F.col("count") >= a.min_user)
                        .select("user_key").cache())
        ref2 = ref1.join(test_user_ok, "user_key", "left_semi")
        test_items, seen = ref2.select("repo_id").distinct(), ref2.select("user_key", "repo_id")
        history = train1  # a test user's history = all their training-window stars on kept repos
    else:
        test_user_ok, test_items, seen, history = user_ok, items, train.select("user_key", "repo_id"), train
    test = (test_all.join(test_user_ok, "user_key", "left_semi").join(test_items, "repo_id", "left_semi")
            .join(seen, ["user_key", "repo_id"], "left_anti"))
    test_users = (test.select("user_key").distinct()
                  .orderBy(F.xxhash64("user_key", F.lit(a.seed))).limit(a.max_test_users).cache())
    test = test.join(test_users, "user_key", "left_semi").select("user_key", "repo_id").cache()

    repo_stars = train.groupBy("repo_id").agg(F.count(F.lit(1)).alias("n"),
                                              F.first("repo_name", ignorenulls=True).alias("repo_name")).cache()
    n_items = items.count()
    head = repo_stars.orderBy(F.desc("n")).limit(max(1, n_items // 100)).select("repo_id").cache()
    stats = {"method": "dataset", "train_stars_raw": train_all.count(), "train_stars": train.count(),
             "train_users": user_ok.count(), "train_repos": n_items, "test_users": test_users.count(),
             "test_stars": test.count(), "start": a.start, "ref_start": a.ref_start,
             "seconds": round(time.time() - t0, 1)}
    record(stats)
    train_test_users = history.join(test_users, "user_key", "left_semi").cache()

    # ---------- evaluation ----------
    def evaluate(name, recs, t_start, extra=None):
        """recs: user_key, repo_id, rank (1 = best), at most kmax per user.
        Spark is lazy: the recommendations are materialised here, so 'seconds' covers
        training + recommending (until this count), 'eval_seconds' the metric computation."""
        recs = recs.join(test_users, "user_key", "left_semi").cache()
        recs.count()
        seconds = time.time() - t_start
        t_eval = time.time()
        n_test = test.groupBy("user_key").agg(F.count(F.lit(1)).alias("n"))
        hits = recs.join(test, ["user_key", "repo_id"])
        gain = 1.0 / F.log2(F.col("rank") + 1)
        per_hit = hits.groupBy("user_key").agg(
            F.sum(F.when(F.col("rank") <= a.k, 1).otherwise(0)).alias("h_k"),
            F.sum(F.when(F.col("rank") <= a.k, gain).otherwise(0.0)).alias("dcg_k"),
            F.count(F.lit(1)).alias("h_m"),
            F.sum(gain).alias("dcg_m"))
        idcg = lambda K: F.expr(f"aggregate(sequence(1, least(n, {K})), 0D, (acc, i) -> acc + 1D / log2(i + 1))")
        u = (n_test.join(per_hit, "user_key", "left").fillna(0)
             .withColumn("idcg_k", idcg(a.k)).withColumn("idcg_m", idcg(a.kmax)))
        m = u.agg(F.avg(F.col("h_k") / F.col("n")).alias("recall_k"),
                  F.avg(F.col("dcg_k") / F.col("idcg_k")).alias("ndcg_k"),
                  F.avg(F.col("h_m") / F.col("n")).alias("recall_m"),
                  F.avg(F.col("dcg_m") / F.col("idcg_m")).alias("ndcg_m")).first()
        topk = recs.where(F.col("rank") <= a.k)
        n_topk = topk.count()
        rec = {"method": name, "seconds": round(seconds, 1),
               f"recall@{a.k}": round(m["recall_k"], 4), f"ndcg@{a.k}": round(m["ndcg_k"], 4),
               f"recall@{a.kmax}": round(m["recall_m"], 4), f"ndcg@{a.kmax}": round(m["ndcg_m"], 4),
               f"coverage@{a.k}": round(topk.select("repo_id").distinct().count() / n_items, 4),
               f"head_share@{a.k}": round(topk.join(head, "repo_id", "left_semi").count() / max(1, n_topk), 4),
               "users_with_recs": recs.select("user_key").distinct().count(),
               "eval_seconds": round(time.time() - t_eval, 1)}
        record({**rec, **(extra or {})})
        recs.unpersist()

    def top_unseen(cands, score_col):
        """cands: user_key, repo_id, score -> drop already-starred, keep kmax best"""
        w = Window.partitionBy("user_key").orderBy(F.desc(score_col), "repo_id")
        return (cands.join(train_test_users.select("user_key", "repo_id"), ["user_key", "repo_id"], "left_anti")
                .withColumn("rank", F.row_number().over(w)).where(F.col("rank") <= a.kmax))

    methods = [m.strip() for m in a.methods.split(",")]

    # ---------- 1. popularity ----------
    if "pop" in methods:
        t = time.time()
        pop = repo_stars.orderBy(F.desc("n"), "repo_id").limit(a.kmax + 500).cache()
        recs = top_unseen(test_users.crossJoin(F.broadcast(pop.select("repo_id", "n"))), "n")
        evaluate("popularity", recs, t)
        (pop.withColumn("rank", F.row_number().over(Window.orderBy(F.desc("n"), "repo_id")))
            .withColumnRenamed("n", "stars").write.mode("overwrite").parquet(f"{out}/popular"))

    # ---------- 2. item-to-item ----------
    if "i2i" in methods:
        t = time.time()
        w = Window.partitionBy("user_key").orderBy(F.desc("ts"))
        capped = (train.withColumn("rn", F.row_number().over(w)).where(F.col("rn") <= a.pair_cap)
                  .select("user_key", "repo_id"))
        x, y = capped.alias("x"), capped.alias("y")
        pairs = (x.join(y, "user_key").where(F.col("x.repo_id") < F.col("y.repo_id"))
                 .groupBy(F.col("x.repo_id").alias("i"), F.col("y.repo_id").alias("j"))
                 .agg(F.count(F.lit(1)).alias("co")))
        pairs = pairs.checkpoint()
        pair_rows_generated = pairs.agg(F.sum("co")).first()[0] or 0
        distinct_pairs = pairs.count()
        n = repo_stars.select("repo_id", "n")
        sim = (pairs.where(F.col("co") >= a.min_co)
               .join(n.withColumnRenamed("repo_id", "i").withColumnRenamed("n", "ni"), "i")
               .join(n.withColumnRenamed("repo_id", "j").withColumnRenamed("n", "nj"), "j")
               .withColumn("sim", F.col("co") / F.sqrt(F.col("ni") * F.col("nj"))))
        both = (sim.select(F.col("i").alias("repo_id"), F.col("j").alias("neighbor_id"), "sim")
                .unionByName(sim.select(F.col("j").alias("repo_id"), F.col("i").alias("neighbor_id"), "sim")))
        wn = Window.partitionBy("repo_id").orderBy(F.desc("sim"), "neighbor_id")
        neigh = both.withColumn("rank", F.row_number().over(wn)).where(F.col("rank") <= 50)
        neigh.write.mode("overwrite").parquet(f"{out}/i2i_neighbors")
        neigh = spark.read.parquet(f"{out}/i2i_neighbors")
        user_recent = (train_test_users.withColumn("rn", F.row_number().over(w))
                       .where(F.col("rn") <= a.pair_cap).select("user_key", "repo_id"))
        cands = (user_recent.join(neigh.drop("rank"), "repo_id")
                 .groupBy("user_key", F.col("neighbor_id").alias("repo_id")).agg(F.sum("sim").alias("score")))
        recs = top_unseen(cands, "score")
        evaluate("item_to_item", recs, t,
                 {"pair_rows_generated": int(pair_rows_generated), "distinct_pairs": int(distinct_pairs),
                  "pair_cap": a.pair_cap, "min_co": a.min_co})

    # ---------- 3. ALS ----------
    if "als" in methods:
        t = time.time()
        uidx = spark.createDataFrame(
            train.select("user_key").distinct().rdd.map(lambda r: r[0]).zipWithIndex(), ["user_key", "uid"])
        iidx = spark.createDataFrame(
            items.rdd.map(lambda r: r[0]).zipWithIndex(), ["repo_id", "iid"])
        forks = (spark.read.parquet(f"{a.tables}/forks").where((F.col("ts") >= start) & (F.col("ts") < split))
                 .select("user_key", "repo_id").distinct())
        inter = (train.select("user_key", "repo_id").withColumn("r", F.lit(1.0))
                 .unionByName(forks.join(train.select("user_key").distinct(), "user_key", "left_semi")
                              .join(items, "repo_id", "left_semi").withColumn("r", F.lit(1.0)))
                 .groupBy("user_key", "repo_id").agg(F.sum("r").alias("r")))
        ratings = inter.join(uidx, "user_key").join(iidx, "repo_id").select("uid", "iid", "r").cache()
        als = ALS(userCol="uid", itemCol="iid", ratingCol="r", implicitPrefs=True,
                  rank=a.als_rank, maxIter=a.als_iter, regParam=a.als_reg, alpha=a.als_alpha,
                  coldStartStrategy="drop", seed=a.seed, checkpointInterval=5)
        model = als.fit(ratings)
        sub = test_users.join(uidx, "user_key").select("uid")
        raw = (model.recommendForUserSubset(sub, a.kmax + 100)
               .select("uid", F.explode("recommendations").alias("rec"))
               .select("uid", F.col("rec.iid").alias("iid"), F.col("rec.rating").alias("score")))
        cands = raw.join(uidx, "uid").join(iidx, "iid").select("user_key", "repo_id", "score")
        recs = top_unseen(cands, "score").cache()
        recs.write.mode("overwrite").parquet(f"{out}/als_recs")
        evaluate("als", recs, t,
                 {"rank": a.als_rank, "iter": a.als_iter, "reg": a.als_reg, "alpha": a.als_alpha,
                  "ratings": ratings.count()})

    spark.createDataFrame([{"json": json.dumps(r)} for r in results]).coalesce(1) \
        .write.mode("append").text(f"{out}/metrics")
    spark.stop()


if __name__ == "__main__":
    main()
