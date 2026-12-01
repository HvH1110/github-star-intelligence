"""Print schema, row count and 2 sample rows of every ETL table. Usage: spark-submit check_tables.py <tables folder>"""
import sys
from pyspark.sql import SparkSession
spark = (SparkSession.builder.appName("check-tables")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
base = sys.argv[1].rstrip("/")
for t in ["stars", "forks", "pr_activity", "repo_meta", "qa_hourly_counts"]:
    df = spark.read.parquet(f"{base}/{t}")
    print(f"== {t}: {df.count():,} rows | columns: {', '.join(df.columns)}")
    df.show(2, truncate=40)
spark.read.json(f"{base}/_runs").select("label", "seconds", "input_files", "events_total", "stars").show(truncate=False)
