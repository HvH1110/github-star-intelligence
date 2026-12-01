"""
Load model outputs into Cassandra (the serving store) with the Spark Cassandra Connector.
Read latency is measured separately by query_demo.py.

Query-first design (course Parts 3-5): one table per question, every read hits ONE partition,
repo names are copied into each table (denormalised) so no read needs a join.

  similar_repos  PRIMARY KEY (repo_id, rank)    "repos like this one"        <- models/i2i_neighbors
  user_recs      PRIMARY KEY (user_key, rank)   "repos you may like"         <- models/als_recs
  popular        PRIMARY KEY (bucket, rank)     popularity baseline          <- models/popular
  repo_by_name   PRIMARY KEY (repo_name)        name -> id lookup            <- tables/stars
  repo_spam      PRIMARY KEY (repo_id)          spam mass + features         <- graph/repo_scores
  suspects       PRIMARY KEY (bucket, rank)     top-N spam mass, >= 50 stars <- graph/repo_scores
Keyspace gha uses replication factor 1 (single local node).

usage:
  spark-submit --packages com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 load_cassandra.py \
      --tables ~/gha-data/tables --models ~/gha-data/models --graph ~/gha-data/graph
"""
import argparse
import json
import time

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

DDL = [
    "CREATE KEYSPACE IF NOT EXISTS gha WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}",
    "CREATE TABLE IF NOT EXISTS gha.similar_repos (repo_id bigint, rank int, neighbor_id bigint, "
    "neighbor_name text, sim double, PRIMARY KEY (repo_id, rank))",
    "CREATE TABLE IF NOT EXISTS gha.user_recs (user_key text, rank int, repo_id bigint, repo_name text, "
    "score double, PRIMARY KEY (user_key, rank))",
    "CREATE TABLE IF NOT EXISTS gha.popular (bucket text, rank int, repo_id bigint, repo_name text, stars bigint, "
    "PRIMARY KEY (bucket, rank))",
    "CREATE TABLE IF NOT EXISTS gha.repo_by_name (repo_name text PRIMARY KEY, repo_id bigint)",
    "CREATE TABLE IF NOT EXISTS gha.repo_spam (repo_id bigint PRIMARY KEY, repo_name text, stars bigint, "
    "forks bigint, merged_prs bigint, pagerank double, trustrank double, spam_mass double, "
    "burst_share double, low_degree_share double)",
    "CREATE TABLE IF NOT EXISTS gha.suspects (bucket text, rank int, repo_id bigint, repo_name text, stars bigint, "
    "forks bigint, spam_mass double, burst_share double, low_degree_share double, PRIMARY KEY (bucket, rank))",
]


def run_cql(spark, statements):
    """Execute CQL with the connector's own Java session (no extra Python driver needed)."""
    jvm = spark.sparkContext._jvm
    connector = jvm.com.datastax.spark.connector.cql.CassandraConnector.apply(spark.sparkContext._jsc.sc().getConf())
    session = connector.openSession()
    try:
        for s in statements:
            session.execute(s)
    finally:
        session.close()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--tables", required=True)
    p.add_argument("--models", required=True)
    p.add_argument("--graph", default=None)
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--suspects", type=int, default=100)
    a = p.parse_args()
    spark = (SparkSession.builder.appName("gha-load-cassandra")
             .config("spark.cassandra.connection.host", a.host)
             .config("spark.cassandra.output.concurrent.writes", "8")
             .getOrCreate())
    run_cql(spark, DDL)

    def save(df, table):
        df = df.cache()
        t = time.time()
        n = df.count()
        (df.write.format("org.apache.spark.sql.cassandra").mode("append")
           .options(keyspace="gha", table=table).save())
        r = {"table": table, "rows": n, "seconds": round(time.time() - t, 1)}
        print("LOADED " + json.dumps(r), flush=True)
        df.unpersist()
        return r

    m = a.models.rstrip("/")
    names = (spark.read.parquet(f"{a.tables.rstrip('/')}/stars").groupBy("repo_id")
             .agg(F.first("repo_name", ignorenulls=True).alias("repo_name")).where(F.col("repo_name").isNotNull())
             .cache())
    stats = [
        save(spark.read.parquet(f"{m}/i2i_neighbors")
             .join(names.withColumnRenamed("repo_id", "neighbor_id").withColumnRenamed("repo_name", "neighbor_name"),
                   "neighbor_id", "left")
             .select("repo_id", "rank", "neighbor_id", "neighbor_name", "sim"), "similar_repos"),
        save(spark.read.parquet(f"{m}/als_recs").join(names, "repo_id", "left")
             .select("user_key", "rank", "repo_id", "repo_name", "score"), "user_recs"),
        save(spark.read.parquet(f"{m}/popular")
             .select(F.lit("all").alias("bucket"), "rank", "repo_id", "repo_name", "stars"), "popular"),
        save(names.select("repo_name", "repo_id"), "repo_by_name"),
    ]
    if a.graph:
        sc = spark.read.parquet(f"{a.graph.rstrip('/')}/repo_scores")
        stats.append(save(sc.select("repo_id", "repo_name", "stars", "forks", "merged_prs", "pagerank",
                                    "trustrank", "spam_mass", "burst_share", "low_degree_share"), "repo_spam"))
        w = Window.orderBy(F.desc("spam_mass"), F.desc("stars"))
        top = (sc.where(F.col("stars") >= 50).orderBy(F.desc("spam_mass"), F.desc("stars")).limit(a.suspects)
               .withColumn("rank", F.row_number().over(w)).withColumn("bucket", F.lit("top")))
        stats.append(save(top.select("bucket", "rank", "repo_id", "repo_name", "stars", "forks", "spam_mass",
                                     "burst_share", "low_degree_share"), "suspects"))
    print("LOAD SUMMARY " + json.dumps(stats))
    spark.stop()


if __name__ == "__main__":
    main()
