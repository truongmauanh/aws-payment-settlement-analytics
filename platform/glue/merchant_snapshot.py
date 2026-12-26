#!/usr/bin/env python3
"""Refresh the merchant dimension snapshot from the source PostgreSQL into S3.

This job is the only pipeline job that touches the operational database. It
reads merchant_master through a Glue JDBC connection, stamps the rows with a
snapshot timestamp, and writes a Parquet snapshot to the data platform bucket.
Downstream jobs read the snapshot from S3 instead of querying the production
database again.
"""
import sys

from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

ARGS = getResolvedOptions(
    sys.argv, ["JOB_NAME", "platform_bucket", "glue_connection", "db_name", "run_id"]
)

sc = SparkContext()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MILLIS")
spark.conf.set("spark.sql.parquet.compression.codec", "snappy")

conf = glue_context.extract_jdbc_conf(ARGS["glue_connection"])
url = conf.get("fullUrl") or conf.get("FULLURL") or conf.get("url") or conf.get("URL")
user = conf.get("user") or conf.get("USERNAME")
password = conf.get("password") or conf.get("PASSWORD")
if not url:
    raise ValueError("Glue connection '%s' has no JDBC URL" % ARGS["glue_connection"])

db_name = ARGS["db_name"]
base, sep, query = url.partition("?")
if db_name and not base.rstrip("/").endswith("/" + db_name):
    base = base.rstrip("/") + "/" + db_name
url = base + (sep + query if sep else "")
if "sslmode=" not in url:
    url = url + ("&" if "?" in url else "?") + "sslmode=require"

df = (
    spark.read.format("jdbc")
    .option("url", url)
    .option("dbtable", "merchant_master")
    .option("user", user)
    .option("password", password)
    .option("driver", "org.postgresql.Driver")
    .load()
)

df = df.select(
    F.col("merchant_id").cast("string").alias("merchant_id"),
    F.col("merchant_name").cast("string").alias("merchant_name"),
    F.col("merchant_category").cast("string").alias("merchant_category"),
    F.col("country").cast("string").alias("country"),
    F.col("status").cast("string").alias("status"),
    F.col("created_at").cast("timestamp").alias("created_at"),
).withColumn("snapshot_ts", F.current_timestamp())

count = df.count()
out = "s3://{}/reference/merchant_master/".format(ARGS["platform_bucket"])
df.write.mode("overwrite").parquet(out)
print(
    "merchant_snapshot: wrote {} rows to {} (run_id={})".format(
        count, out, ARGS["run_id"]
    )
)
