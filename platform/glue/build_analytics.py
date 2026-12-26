#!/usr/bin/env python3
"""Build the payment & settlement analytics layers from the raw source files.

Layers written to the data platform bucket:

    silver/payments/       one row per payment transaction (normalized, deduped)
    silver/fees/           one row per fee record
    silver/settlements/    one row per settlement record
    gold/fact_payments/    payments enriched with the merchant dimension
    gold/fact_fees/        fees enriched with payment + merchant context
    gold/fact_settlements/ settlements enriched with payment + merchant context
    gold/agg_payment_hourly/
    gold/agg_fee_daily/
    gold/agg_settlement_daily/
    quarantine/<dataset>/  rows that failed critical data-quality checks
    _dq/                   data-quality report (JSON)
    _control/              run manifest (JSON)

The key correctness rule is that fees are aggregated per transaction before
they are joined to payments (fees are 1:N). This prevents the classic fan-out
that would inflate Gross Payment Amount.
"""
import json
import sys
from datetime import datetime, timezone

import boto3
from awsglue.utils import getResolvedOptions
from pyspark.sql import SparkSession, Window, functions as F, types as T

ARGS = getResolvedOptions(
    sys.argv, ["JOB_NAME", "source_bucket", "platform_bucket", "run_id"]
)
SOURCE_BUCKET = ARGS["source_bucket"]
PLATFORM_BUCKET = ARGS["platform_bucket"]
RUN_ID = ARGS["run_id"]
SAFE_RUN_ID = "".join(
    c if (c.isalnum() or c in "-_.=") else "-" for c in RUN_ID
)

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MILLIS")
spark.conf.set("spark.sql.parquet.compression.codec", "snappy")

sc = spark.sparkContext


def log(message):
    print("build_analytics: " + message)


def path_exists(path):
    jpath = sc._jvm.org.apache.hadoop.fs.Path(path)
    fs = jpath.getFileSystem(sc._jsc.hadoopConfiguration())
    return fs.exists(jpath)


def read_json(path, schema):
    if not path_exists(path):
        log("path does not exist yet: " + path)
        return spark.createDataFrame([], schema)
    df = spark.read.schema(schema).json(path)
    return df.select(*[field.name for field in schema.fields])


def write_parquet(df, path, partition_by=None):
    writer = df.write.mode("overwrite").option("compression", "snappy")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.parquet(path)


def to_python(value):
    if value is None:
        return None
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return value


def field(name, dtype):
    return T.StructField(name, dtype, True)


CARD_SCHEMA = T.StructType(
    [
        field("transaction_id", T.StringType()),
        field("merchant_id", T.StringType()),
        field("customer_id", T.StringType()),
        field("card_network", T.StringType()),
        field("amount", T.LongType()),
        field("currency", T.StringType()),
        field("status", T.StringType()),
        field("created_at", T.StringType()),
    ]
)

BANK_SCHEMA = T.StructType(
    [
        field("transfer_ref", T.StringType()),
        field("merchant_ref", T.StringType()),
        field("payer_ref", T.StringType()),
        field("transfer_amount", T.StringType()),
        field("ccy", T.StringType()),
        field("transfer_status", T.StringType()),
        field("event_time", T.StringType()),
    ]
)

EWALLET_SCHEMA = T.StructType(
    [
        field("txn_no", T.StringType()),
        field("merchant", T.StringType()),
        field("wallet_user", T.StringType()),
        field("gross_amount", T.LongType()),
        field("currency", T.StringType()),
        field("result", T.StringType()),
        field("txn_ts", T.LongType()),
    ]
)

FEE_SCHEMA = T.StructType(
    [
        field("fee_id", T.StringType()),
        field("transaction_ref", T.StringType()),
        field("fee_type", T.StringType()),
        field("fee_amount", T.LongType()),
        field("currency", T.StringType()),
        field("calculated_at", T.StringType()),
    ]
)

SETTLEMENT_SCHEMA = T.StructType(
    [
        field("settlement_id", T.StringType()),
        field("merchant_id", T.StringType()),
        field("transaction_ref", T.StringType()),
        field("settled_amount", T.LongType()),
        field("currency", T.StringType()),
        field("settlement_status", T.StringType()),
        field("settled_at", T.StringType()),
    ]
)

MERCHANT_SCHEMA = T.StructType(
    [
        field("merchant_id", T.StringType()),
        field("merchant_name", T.StringType()),
        field("merchant_category", T.StringType()),
        field("country", T.StringType()),
        field("status", T.StringType()),
        field("created_at", T.TimestampType()),
        field("snapshot_ts", T.TimestampType()),
    ]
)


def normalize_status(column):
    value = F.upper(F.trim(column))
    return (
        F.when(value.isin("SUCCESS", "COMPLETED", "PAID"), F.lit("SUCCESS"))
        .when(value.isin("FAILED", "REJECTED", "DECLINED"), F.lit("FAILED"))
        .when(value == "PENDING", F.lit("PENDING"))
        .otherwise(F.lit("UNKNOWN"))
    )


def method_from_ref(column):
    return (
        F.when(column.startswith("CARD-"), F.lit("CARD"))
        .when(column.startswith("BANK-"), F.lit("BANK_TRANSFER"))
        .when(column.startswith("EW-"), F.lit("E_WALLET"))
        .otherwise(F.lit("UNKNOWN"))
    )


def missing(column):
    return F.col(column).isNull() | (F.trim(F.col(column)) == "")


# ---------------------------------------------------------------------------
# 1. Normalize the three payment channels into one transaction grain
# ---------------------------------------------------------------------------
card = read_json(
    "s3://{}/raw/payments/card/".format(SOURCE_BUCKET), CARD_SCHEMA
)
bank = read_json(
    "s3://{}/raw/payments/bank_transfer/".format(SOURCE_BUCKET), BANK_SCHEMA
)
ewallet = read_json(
    "s3://{}/raw/payments/e_wallet/".format(SOURCE_BUCKET), EWALLET_SCHEMA
)

card_norm = card.select(
    F.col("transaction_id").cast("string").alias("transaction_id"),
    F.lit("CARD").alias("payment_method"),
    F.col("merchant_id").cast("string").alias("merchant_id"),
    F.col("customer_id").cast("string").alias("customer_id"),
    F.col("amount").cast("long").alias("amount"),
    F.coalesce(F.upper(F.trim(F.col("currency"))), F.lit("VND")).alias("currency"),
    F.col("status").cast("string").alias("status_raw"),
    F.to_timestamp(F.col("created_at"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias(
        "event_time"
    ),
    F.col("card_network").cast("string").alias("channel_detail"),
)

bank_norm = bank.select(
    F.col("transfer_ref").cast("string").alias("transaction_id"),
    F.lit("BANK_TRANSFER").alias("payment_method"),
    F.col("merchant_ref").cast("string").alias("merchant_id"),
    F.col("payer_ref").cast("string").alias("customer_id"),
    F.regexp_replace(F.col("transfer_amount"), ",", "").cast("long").alias("amount"),
    F.coalesce(F.upper(F.trim(F.col("ccy"))), F.lit("VND")).alias("currency"),
    F.col("transfer_status").cast("string").alias("status_raw"),
    F.to_timestamp(F.col("event_time"), "yyyy-MM-dd HH:mm:ss").alias("event_time"),
    F.lit(None).cast("string").alias("channel_detail"),
)

ewallet_norm = ewallet.select(
    F.col("txn_no").cast("string").alias("transaction_id"),
    F.lit("E_WALLET").alias("payment_method"),
    F.col("merchant").cast("string").alias("merchant_id"),
    F.col("wallet_user").cast("string").alias("customer_id"),
    F.col("gross_amount").cast("long").alias("amount"),
    F.coalesce(F.upper(F.trim(F.col("currency"))), F.lit("VND")).alias("currency"),
    F.col("result").cast("string").alias("status_raw"),
    F.timestamp_seconds(F.col("txn_ts").cast("long")).alias("event_time"),
    F.lit(None).cast("string").alias("channel_detail"),
)

payments_raw = card_norm.unionByName(bank_norm).unionByName(ewallet_norm)
payments_raw = payments_raw.withColumn(
    "status_norm", normalize_status(F.col("status_raw"))
).withColumn("is_success", F.col("status_norm") == "SUCCESS")

payments_raw_count = payments_raw.count()
payments_raw = payments_raw.withColumn(
    "_row_id", F.monotonically_increasing_id()
)
pay_window = Window.partitionBy(
    "payment_method",
    "transaction_id",
    F.when(F.col("transaction_id").isNull(), F.col("_row_id")).otherwise(F.lit(-1)),
).orderBy(F.col("event_time").desc_nulls_last())
payments_dedup = (
    payments_raw.withColumn("_rn", F.row_number().over(pay_window))
    .filter(F.col("_rn") == 1)
    .drop("_rn", "_row_id")
)
payments_dedup_count = payments_dedup.count()
payments_duplicate_count = payments_raw_count - payments_dedup_count

payments_all = (
    payments_dedup.withColumn(
        "dq_reason",
        F.concat_ws(
            ";",
            F.when(missing("transaction_id"), F.lit("missing_transaction_id")),
            F.when(missing("merchant_id"), F.lit("missing_merchant_id")),
            F.when(F.col("event_time").isNull(), F.lit("invalid_event_time")),
            F.when(
                F.col("amount").isNull() | (F.col("amount") <= 0),
                F.lit("invalid_amount"),
            ),
        ),
    )
    .withColumn(
        "dt",
        F.coalesce(
            F.date_format(F.col("event_time"), "yyyy-MM-dd"),
            F.date_format(F.current_timestamp(), "yyyy-MM-dd"),
        ),
    )
    .withColumn("hour", F.hour(F.col("event_time")))
)

payments_valid = (
    payments_all.filter(F.col("dq_reason") == "")
    .drop("dq_reason")
    .withColumn("ingested_at", F.current_timestamp())
)
payments_quarantine = payments_all.filter(F.col("dq_reason") != "")

# ---------------------------------------------------------------------------
# 2. Merchant dimension: analytical copy, never queried live by every job
# ---------------------------------------------------------------------------
merchant_path = "s3://{}/reference/merchant_master/".format(PLATFORM_BUCKET)
if path_exists(merchant_path):
    merchant_dim = spark.read.schema(MERCHANT_SCHEMA).parquet(merchant_path)
else:
    log("merchant snapshot is missing; continuing with an empty dimension")
    merchant_dim = spark.createDataFrame([], MERCHANT_SCHEMA)

merchant_window = Window.partitionBy("merchant_id").orderBy(
    F.col("snapshot_ts").desc_nulls_last()
)
merchant_dim = (
    merchant_dim.withColumn("_rn", F.row_number().over(merchant_window))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
    .select(
        F.col("merchant_id").alias("merchant_id"),
        F.col("merchant_name").alias("merchant_name"),
        F.col("merchant_category").alias("merchant_category"),
        F.col("country").alias("merchant_country"),
        F.col("status").alias("merchant_status"),
        F.col("created_at").alias("merchant_created_at"),
    )
)

fact_payments = (
    payments_valid.join(merchant_dim, on="merchant_id", how="left")
    .withColumn("is_unknown_merchant", F.col("merchant_name").isNull())
    .select(
        "transaction_id",
        "payment_method",
        "merchant_id",
        "customer_id",
        "amount",
        "currency",
        "status_raw",
        "event_time",
        "channel_detail",
        "status_norm",
        "is_success",
        "dt",
        "hour",
        "ingested_at",
        "merchant_name",
        "merchant_category",
        "merchant_country",
        "merchant_status",
        "merchant_created_at",
        "is_unknown_merchant",
    )
)

# ---------------------------------------------------------------------------
# 3. Fees: one row per fee record, 1:N with payments
# ---------------------------------------------------------------------------
fees = read_json("s3://{}/raw/fees/".format(SOURCE_BUCKET), FEE_SCHEMA)
fees_norm = fees.select(
    F.col("fee_id").cast("string").alias("fee_id"),
    F.col("transaction_ref").cast("string").alias("transaction_ref"),
    method_from_ref(F.col("transaction_ref")).alias("payment_method"),
    F.upper(F.trim(F.col("fee_type"))).alias("fee_type"),
    F.col("fee_amount").cast("long").alias("fee_amount"),
    F.coalesce(F.upper(F.trim(F.col("currency"))), F.lit("VND")).alias("currency"),
    F.to_timestamp(F.col("calculated_at"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias(
        "fee_time"
    ),
)

fees_raw_count = fees_norm.count()
fees_norm = fees_norm.withColumn("_row_id", F.monotonically_increasing_id())
fee_window = Window.partitionBy(
    "fee_id",
    F.when(F.col("fee_id").isNull(), F.col("_row_id")).otherwise(F.lit(-1)),
).orderBy(F.col("fee_time").desc_nulls_last())
fees_dedup = (
    fees_norm.withColumn("_rn", F.row_number().over(fee_window))
    .filter(F.col("_rn") == 1)
    .drop("_rn", "_row_id")
)
fees_duplicate_count = fees_raw_count - fees_dedup.count()

fees_all = (
    fees_dedup.withColumn(
        "dq_reason",
        F.concat_ws(
            ";",
            F.when(missing("fee_id"), F.lit("missing_fee_id")),
            F.when(missing("transaction_ref"), F.lit("missing_transaction_ref")),
            F.when(F.col("fee_time").isNull(), F.lit("invalid_fee_time")),
            F.when(
                F.col("fee_amount").isNull() | (F.col("fee_amount") <= 0),
                F.lit("invalid_fee_amount"),
            ),
        ),
    )
    .withColumn(
        "dt",
        F.coalesce(
            F.date_format(F.col("fee_time"), "yyyy-MM-dd"),
            F.date_format(F.current_timestamp(), "yyyy-MM-dd"),
        ),
    )
    .withColumn("hour", F.hour(F.col("fee_time")))
)

fees_valid = fees_all.filter(F.col("dq_reason") == "").drop("dq_reason")
fees_quarantine = fees_all.filter(F.col("dq_reason") != "")

pay_lookup = payments_valid.select(
    F.col("transaction_id").alias("transaction_ref"),
    F.col("payment_method").alias("payment_method"),
    F.col("merchant_id").alias("payment_merchant_id"),
)

fact_fees = (
    fees_valid.join(
        pay_lookup, on=["transaction_ref", "payment_method"], how="left"
    )
    .withColumn("merchant_id", F.col("payment_merchant_id"))
    .withColumn("is_unknown_transaction", F.col("payment_merchant_id").isNull())
    .drop("payment_merchant_id")
    .join(merchant_dim, on="merchant_id", how="left")
    .withColumn("is_unknown_merchant", F.col("merchant_name").isNull())
    .select(
        "fee_id",
        "transaction_ref",
        "payment_method",
        "merchant_id",
        "fee_type",
        "fee_amount",
        "currency",
        "fee_time",
        "dt",
        "hour",
        "is_unknown_transaction",
        "merchant_name",
        "merchant_category",
        "merchant_country",
        "merchant_status",
        "merchant_created_at",
        "is_unknown_merchant",
    )
)

# ---------------------------------------------------------------------------
# 4. Settlements: one row per settlement record, linked back to payments
# ---------------------------------------------------------------------------
settlements = read_json(
    "s3://{}/raw/settlements/".format(SOURCE_BUCKET), SETTLEMENT_SCHEMA
)
settlements_norm = settlements.select(
    F.col("settlement_id").cast("string").alias("settlement_id"),
    F.col("merchant_id").cast("string").alias("merchant_id"),
    F.col("transaction_ref").cast("string").alias("transaction_ref"),
    F.col("settled_amount").cast("long").alias("settled_amount"),
    F.coalesce(F.upper(F.trim(F.col("currency"))), F.lit("VND")).alias("currency"),
    F.upper(F.trim(F.col("settlement_status"))).alias("settlement_status"),
    F.to_timestamp(F.col("settled_at"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias(
        "settlement_time"
    ),
    method_from_ref(F.col("transaction_ref")).alias("payment_method"),
)

settlements_raw_count = settlements_norm.count()
settlements_norm = settlements_norm.withColumn(
    "_row_id", F.monotonically_increasing_id()
)
settlement_window = Window.partitionBy(
    "settlement_id",
    F.when(
        F.col("settlement_id").isNull(), F.col("_row_id")
    ).otherwise(F.lit(-1)),
).orderBy(F.col("settlement_time").desc_nulls_last())
settlements_dedup = (
    settlements_norm.withColumn("_rn", F.row_number().over(settlement_window))
    .filter(F.col("_rn") == 1)
    .drop("_rn", "_row_id")
)
settlements_duplicate_count = settlements_raw_count - settlements_dedup.count()

settlements_all = (
    settlements_dedup.withColumn(
        "dq_reason",
        F.concat_ws(
            ";",
            F.when(missing("settlement_id"), F.lit("missing_settlement_id")),
            F.when(missing("merchant_id"), F.lit("missing_merchant_id")),
            F.when(missing("transaction_ref"), F.lit("missing_transaction_ref")),
            F.when(
                F.col("settlement_time").isNull(), F.lit("invalid_settlement_time")
            ),
            F.when(
                F.col("settled_amount").isNull() | (F.col("settled_amount") < 0),
                F.lit("invalid_settled_amount"),
            ),
        ),
    )
    .withColumn(
        "dt",
        F.coalesce(
            F.date_format(F.col("settlement_time"), "yyyy-MM-dd"),
            F.date_format(F.current_timestamp(), "yyyy-MM-dd"),
        ),
    )
    .withColumn("hour", F.hour(F.col("settlement_time")))
)

settlements_valid = settlements_all.filter(F.col("dq_reason") == "").drop(
    "dq_reason"
)
settlements_quarantine = settlements_all.filter(F.col("dq_reason") != "")

fact_settlements = (
    settlements_valid.join(
        pay_lookup, on=["transaction_ref", "payment_method"], how="left"
    )
    .withColumn("is_unknown_transaction", F.col("payment_merchant_id").isNull())
    .withColumn(
        "merchant_id_mismatch",
        F.col("payment_merchant_id").isNotNull()
        & (F.col("merchant_id") != F.col("payment_merchant_id")),
    )
    .drop("payment_merchant_id")
    .join(merchant_dim, on="merchant_id", how="left")
    .withColumn("is_unknown_merchant", F.col("merchant_name").isNull())
    .select(
        "settlement_id",
        "transaction_ref",
        "payment_method",
        "merchant_id",
        "settled_amount",
        "currency",
        "settlement_status",
        "settlement_time",
        "dt",
        "hour",
        "is_unknown_transaction",
        "merchant_id_mismatch",
        "merchant_name",
        "merchant_category",
        "merchant_country",
        "merchant_status",
        "merchant_created_at",
        "is_unknown_merchant",
    )
)

# ---------------------------------------------------------------------------
# 5. Gold aggregates
#    Fees are pre-aggregated per transaction BEFORE joining payments, so a
#    transaction with two fee records still contributes its amount exactly once.
# ---------------------------------------------------------------------------
fee_by_transaction = fees_valid.groupBy("transaction_ref").agg(
    F.sum("fee_amount").alias("total_fee_amount"),
    F.sum(
        F.when(F.col("fee_type") == "PROCESSING", F.col("fee_amount")).otherwise(0)
    ).alias("processing_fee_amount"),
    F.sum(
        F.when(F.col("fee_type") == "PLATFORM", F.col("fee_amount")).otherwise(0)
    ).alias("platform_fee_amount"),
)

settled_latest = (
    settlements_valid.filter(F.col("settlement_status") == "SETTLED")
    .withColumn(
        "_rn",
        F.row_number().over(
            Window.partitionBy("transaction_ref").orderBy(
                F.col("settlement_time").desc_nulls_last()
            )
        ),
    )
    .filter(F.col("_rn") == 1)
    .drop("_rn")
    .select(
        F.col("transaction_ref").alias("transaction_ref"),
        F.col("settled_amount").alias("settled_amount"),
        F.col("settlement_time").alias("settled_at"),
    )
)

payments_enriched = (
    fact_payments.join(
        fee_by_transaction.withColumnRenamed("transaction_ref", "transaction_id"),
        on="transaction_id",
        how="left",
    )
    .join(
        settled_latest.withColumnRenamed("transaction_ref", "transaction_id"),
        on="transaction_id",
        how="left",
    )
    .na.fill(
        {
            "total_fee_amount": 0,
            "processing_fee_amount": 0,
            "platform_fee_amount": 0,
            "settled_amount": 0,
        }
    )
    .withColumn("is_settled", F.col("settled_at").isNotNull())
    .withColumn(
        "unsettled_amount",
        F.when(
            F.col("is_success"),
            F.col("amount")
            - F.col("total_fee_amount")
            - F.col("settled_amount"),
        ).otherwise(F.lit(0)),
    )
)

agg_payment_hourly = payments_enriched.groupBy(
    "dt", "hour", "merchant_id", "merchant_name", "merchant_category", "payment_method"
).agg(
    F.sum(F.when(F.col("is_success"), F.col("amount")).otherwise(0)).alias(
        "gross_payment_amount"
    ),
    F.count(F.lit(1)).alias("txn_count"),
    F.sum(F.when(F.col("is_success"), 1).otherwise(0)).alias("success_count"),
    F.sum(F.when(~F.col("is_success"), 1).otherwise(0)).alias("failed_count"),
    F.sum("total_fee_amount").alias("total_fee_amount"),
    F.sum("processing_fee_amount").alias("processing_fee_amount"),
    F.sum("platform_fee_amount").alias("platform_fee_amount"),
    F.sum(F.when(F.col("is_success"), F.col("settled_amount")).otherwise(0)).alias(
        "settled_amount"
    ),
    F.sum(F.when(F.col("is_success"), F.col("unsettled_amount")).otherwise(0)).alias(
        "unsettled_amount"
    ),
    F.sum(F.when(F.col("is_success") & F.col("is_settled"), 1).otherwise(0)).alias(
        "settled_count"
    ),
    F.sum(F.when(F.col("is_success") & ~F.col("is_settled"), 1).otherwise(0)).alias(
        "unsettled_count"
    ),
)

agg_fee_daily = fact_fees.groupBy(
    "dt", "fee_type", "merchant_id", "merchant_name", "merchant_category", "payment_method"
).agg(
    F.sum("fee_amount").alias("total_fee_amount"),
    F.count(F.lit(1)).alias("fee_count"),
)

agg_settlement_daily = (
    fact_settlements.filter(F.col("settlement_status") == "SETTLED")
    .groupBy("dt", "merchant_id", "merchant_name", "merchant_category", "payment_method")
    .agg(
        F.sum("settled_amount").alias("settled_amount"),
        F.count(F.lit(1)).alias("settled_count"),
    )
)

# ---------------------------------------------------------------------------
# 6. Write the layers
# ---------------------------------------------------------------------------
silver_base = "s3://{}/silver/".format(PLATFORM_BUCKET)
gold_base = "s3://{}/gold/".format(PLATFORM_BUCKET)

write_parquet(payments_valid, silver_base + "payments/", ["dt"])
write_parquet(fees_valid, silver_base + "fees/", ["dt"])
write_parquet(settlements_valid, silver_base + "settlements/", ["dt"])

write_parquet(fact_payments, gold_base + "fact_payments/", ["dt"])
write_parquet(fact_fees, gold_base + "fact_fees/", ["dt"])
write_parquet(fact_settlements, gold_base + "fact_settlements/", ["dt"])
write_parquet(agg_payment_hourly, gold_base + "agg_payment_hourly/", ["dt"])
write_parquet(agg_fee_daily, gold_base + "agg_fee_daily/", ["dt"])
write_parquet(agg_settlement_daily, gold_base + "agg_settlement_daily/", ["dt"])


def write_quarantine(df, dataset):
    if df.limit(1).count() == 0:
        return 0
    rows = df.count()
    write_parquet(
        df,
        "s3://{}/quarantine/{}/".format(PLATFORM_BUCKET, dataset),
        ["dt"],
    )
    return rows


payments_quarantined = write_quarantine(payments_quarantine, "payments")
fees_quarantined = write_quarantine(fees_quarantine, "fees")
settlements_quarantined = write_quarantine(settlements_quarantine, "settlements")

# ---------------------------------------------------------------------------
# 7. Data quality report + manifest
# ---------------------------------------------------------------------------
pay_stats = fact_payments.agg(
    F.count(F.lit(1)).alias("valid_payments"),
    F.sum(F.when(F.col("is_success"), 1).otherwise(0)).alias("successful_payments"),
    F.sum(F.when(F.col("is_success"), F.col("amount")).otherwise(0)).alias(
        "gross_payment_amount"
    ),
    F.sum(F.when(F.col("is_unknown_merchant"), 1).otherwise(0)).alias(
        "payments_unknown_merchant"
    ),
    F.sum(F.when(F.col("status_norm") == "UNKNOWN", 1).otherwise(0)).alias(
        "payments_unknown_status"
    ),
).first().asDict()

fee_stats = fees_valid.agg(
    F.count(F.lit(1)).alias("valid_fees"),
    F.sum("fee_amount").alias("total_fee_amount"),
    F.sum(F.when(F.col("payment_method") == "UNKNOWN", 1).otherwise(0)).alias(
        "fees_unknown_method"
    ),
).first().asDict()

settlement_stats = settlements_valid.agg(
    F.count(F.lit(1)).alias("valid_settlements"),
    F.sum(
        F.when(F.col("settlement_status") == "SETTLED", F.col("settled_amount")).otherwise(0)
    ).alias("settled_amount"),
).first().asDict()

reconciliation_stats = (
    payments_enriched.filter(F.col("is_success") & F.col("is_settled"))
    .withColumn(
        "expected_settled",
        F.col("amount") - F.col("total_fee_amount"),
    )
    .withColumn(
        "settlement_diff",
        F.col("settled_amount") - F.col("expected_settled"),
    )
    .agg(
        F.count(F.lit(1)).alias("checked_transactions"),
        F.sum(F.when(F.abs(F.col("settlement_diff")) > 1, 1).otherwise(0)).alias(
            "mismatched_transactions"
        ),
    )
    .first()
    .asDict()
)

event_range = fact_payments.agg(
    F.min("event_time").alias("min_event_time"),
    F.max("event_time").alias("max_event_time"),
).first().asDict()

missing_transaction_keys = payments_quarantine.filter(
    F.col("dq_reason").contains("missing_transaction_id")
).count()
unknown_settlement_transactions = fact_settlements.filter(
    F.col("is_unknown_transaction")
).count()
settlement_merchant_mismatches = fact_settlements.filter(
    F.col("merchant_id_mismatch")
).count()

critical_failures = []
if not pay_stats.get("valid_payments"):
    critical_failures.append("no_valid_payments")
if missing_transaction_keys > 0:
    critical_failures.append("missing_transaction_keys")
if (
    payments_raw_count > 0
    and (payments_duplicate_count / float(payments_raw_count)) > 0.05
):
    critical_failures.append("payment_duplicate_rate_gt_5pct")

report = {
    "run_id": RUN_ID,
    "generated_at": datetime.now(timezone.utc).isoformat(),
    "source_bucket": SOURCE_BUCKET,
    "platform_bucket": PLATFORM_BUCKET,
    "payments": {
        "raw_rows": payments_raw_count,
        "duplicates_removed": payments_duplicate_count,
        "valid_rows": pay_stats.get("valid_payments"),
        "quarantined_rows": payments_quarantined,
        "missing_transaction_keys": missing_transaction_keys,
        "successful_rows": pay_stats.get("successful_payments"),
        "unknown_merchant_rows": pay_stats.get("payments_unknown_merchant"),
        "unknown_status_rows": pay_stats.get("payments_unknown_status"),
        "gross_payment_amount": pay_stats.get("gross_payment_amount"),
        "min_event_time": to_python(event_range.get("min_event_time")),
        "max_event_time": to_python(event_range.get("max_event_time")),
    },
    "fees": {
        "raw_rows": fees_raw_count,
        "duplicates_removed": fees_duplicate_count,
        "valid_rows": fee_stats.get("valid_fees"),
        "quarantined_rows": fees_quarantined,
        "unknown_payment_method_rows": fee_stats.get("fees_unknown_method"),
        "total_fee_amount": fee_stats.get("total_fee_amount"),
    },
    "settlements": {
        "raw_rows": settlements_raw_count,
        "duplicates_removed": settlements_duplicate_count,
        "valid_rows": settlement_stats.get("valid_settlements"),
        "quarantined_rows": settlements_quarantined,
        "settled_amount": settlement_stats.get("settled_amount"),
        "unknown_transaction_rows": unknown_settlement_transactions,
        "merchant_id_mismatch_rows": settlement_merchant_mismatches,
    },
    "reconciliation": {
        "checked_transactions": reconciliation_stats.get("checked_transactions"),
        "mismatched_transactions": reconciliation_stats.get(
            "mismatched_transactions"
        ),
        "note": "expected settlement = payment amount - total fee, checked only for settled successful payments",
    },
    "critical_failures": critical_failures,
}

body = json.dumps(report, indent=2, default=str).encode("utf-8")
s3 = boto3.client("s3")
s3.put_object(
    Bucket=PLATFORM_BUCKET,
    Key="_dq/run_id={}/dq_report.json".format(SAFE_RUN_ID),
    Body=body,
    ContentType="application/json",
)
s3.put_object(
    Bucket=PLATFORM_BUCKET,
    Key="_dq/latest.json",
    Body=body,
    ContentType="application/json",
)

manifest = {
    "run_id": RUN_ID,
    "generated_at": report["generated_at"],
    "payments_valid": pay_stats.get("valid_payments"),
    "fees_valid": fee_stats.get("valid_fees"),
    "settlements_valid": settlement_stats.get("valid_settlements"),
    "gross_payment_amount": pay_stats.get("gross_payment_amount"),
    "total_fee_amount": fee_stats.get("total_fee_amount"),
    "settled_amount": settlement_stats.get("settled_amount"),
    "critical_failures": critical_failures,
}
manifest_body = json.dumps(manifest, indent=2, default=str).encode("utf-8")
s3.put_object(
    Bucket=PLATFORM_BUCKET,
    Key="_control/run_id={}/manifest.json".format(SAFE_RUN_ID),
    Body=manifest_body,
    ContentType="application/json",
)
s3.put_object(
    Bucket=PLATFORM_BUCKET,
    Key="_control/latest.json",
    Body=manifest_body,
    ContentType="application/json",
)

log(json.dumps(report, indent=2, default=str))

if critical_failures:
    raise Exception(
        "Critical data quality checks failed: " + ", ".join(critical_failures)
    )

log("build complete")
