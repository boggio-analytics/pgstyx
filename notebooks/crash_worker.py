"""Standalone PGStyx streaming job — run as a separate process so the notebook can
`kill -9` it like a real crashing streaming job.

Usage:  crash_worker.py <table> <checkpoint> <append|exactly_once> <pgstyx_version> <rows_per_second>
Reads the Enterprise license key from the PGSTYX_LICENSE_KEY environment variable, and connects to the
docker-compose Postgres (localhost:5432/demo, user/pass pgstyx/pgstyx).
"""
import sys, os
from pyspark.sql import SparkSession, functions as F

table, checkpoint, mode, version, rps = sys.argv[1:6]

spark = (SparkSession.builder.appName("pgstyx-crash-worker").master("local[*]")
         .config("spark.jars.packages", f"com.pgstyx:pgstyx-spark4_2.13:{version}")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

src = (spark.readStream.format("rate")
       .option("rowsPerSecond", int(rps)).option("numPartitions", 8).load())
sdf = src.select(F.col("value").alias("id"), F.col("timestamp").alias("event_time"))

w = (sdf.writeStream.format("pgstyx")
     .option("url", "jdbc:postgresql://localhost:5432/demo")
     .option("dbtable", table).option("user", "pgstyx").option("password", "pgstyx")
     .option("writeMode", "append")
     .option("licenseKey", os.environ["PGSTYX_LICENSE_KEY"])
     .option("checkpointLocation", checkpoint)
     .trigger(processingTime="1 seconds"))
if mode == "exactly_once":
    w = w.option("streamingExactlyOnce", "true")

w.start().awaitTermination()
