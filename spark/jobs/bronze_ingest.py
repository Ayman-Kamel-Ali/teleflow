"""
TeleFlow — Spark Bronze Job
Ingests raw CDR CSV files, enforces schema, adds audit columns.
Writes partitioned Parquet to the bronze zone.

Usage:
    spark-submit spark/jobs/bronze_ingest.py --date 2024-01-01
"""

import argparse
import sys
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
)

# ── Schema ─────────────────────────────────────────────────────────────────────
CDR_RAW_SCHEMA = StructType([
    StructField("cdr_id",           StringType(),  nullable=False),
    StructField("caller_msisdn",    StringType(),  nullable=False),
    StructField("callee_msisdn",    StringType(),  nullable=False),
    StructField("call_start_ts",    StringType(),  nullable=True),   # parsed below
    StructField("duration_seconds", IntegerType(), nullable=True),
    StructField("call_type",        StringType(),  nullable=True),
    StructField("cell_tower_id",    StringType(),  nullable=True),
    StructField("roaming_flag",     IntegerType(), nullable=True),
    StructField("call_status",      StringType(),  nullable=True),
    StructField("ingestion_date",   StringType(),  nullable=True),
    StructField("_corrupt_record", StringType(), nullable=True),
])

# ── Constants ──────────────────────────────────────────────────────────────────
RAW_BASE_PATH    = "/opt/airflow/data/raw"
BRONZE_BASE_PATH = "/opt/airflow/data/bronze"
QUARANTINE_BASE_PATH = "/opt/airflow/data/quarantine"

# Quarantine lifecycle columns. The values match spark/jobs/quarantine_retry.py
# (asserted by tests/test_quarantine_retry.py); they are repeated here rather
# than imported because this job is launched as a script, not as a package.
QUARANTINE_REASON_CSV_PARSE = "csv_parse_error"
QUARANTINE_STATUS_PENDING   = "QUARANTINED"


def build_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("TeleFlow-Bronze-Ingest")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )


def split_corrupt_records(df):
    """Separate parser-rejected CSV rows from records safe for the bronze zone."""
    if "_corrupt_record" not in df.columns:
        raise ValueError("input schema must include the _corrupt_record field")

    rejected = df.filter(F.col("_corrupt_record").isNotNull())
    accepted = df.filter(F.col("_corrupt_record").isNull()).drop("_corrupt_record")
    return accepted, rejected


def write_quarantine(df, date_str: str, output_path=QUARANTINE_BASE_PATH):
    """
    Persist malformed source rows separately, retaining the original raw line.

    Each row also carries the reason it was rejected and the lifecycle columns
    the quarantine retry job (`quarantine_retry.py`) maintains: how many retry
    attempts it has had, its status, and when it was first and last seen.
    """
    (
        df.withColumn("ingestion_date", F.lit(date_str))
        .withColumn("rejection_reason", F.lit(QUARANTINE_REASON_CSV_PARSE))
        .withColumn("attempt_count", F.lit(0))
        .withColumn("status", F.lit(QUARANTINE_STATUS_PENDING))
        .withColumn("first_quarantined_at", F.current_timestamp())
        .withColumn("last_attempt_at", F.lit(None).cast("timestamp"))
        .withColumn("last_rejection_reason", F.lit(None).cast("string"))
        .write
        .mode("append")
        .partitionBy("ingestion_date")
        .parquet(str(output_path))
    )


def run(date_str: str):
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    print(f"[Bronze] Processing date: {date_str}")

    # ── Read raw CSV ───────────────────────────────────────────────────────────
    input_path = f"{RAW_BASE_PATH}/cdr_{date_str}.csv"
    df_raw = (
        spark.read
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(CDR_RAW_SCHEMA)
        .csv(input_path)
    )

    raw_count = df_raw.count()
    print(f"[Bronze] Raw records read: {raw_count:,}")

    # ── Preserve malformed rows before dropping them from bronze ───────────────
    df_accepted, df_quarantine = split_corrupt_records(df_raw)
    write_quarantine(df_quarantine, date_str)
    print(
        f"[Bronze] Corrupt rows, if present, are preserved under "
        f"{QUARANTINE_BASE_PATH}/ingestion_date={date_str}/"
    )

    # ── Cast & enrich accepted rows ────────────────────────────────────────────
    df_bronze = (
        df_accepted
        .withColumn(
            "call_start_ts",
            F.to_timestamp(F.col("call_start_ts"), "yyyy-MM-dd HH:mm:ss")
        )
        .withColumn("call_hour", F.hour(F.col("call_start_ts")))
        .withColumn("bronze_ingested_at", F.current_timestamp())
        .withColumn("source_file", F.lit(f"cdr_{date_str}.csv"))
        .withColumn("ingestion_date", F.lit(date_str))
    )

    # ── Write Parquet, partitioned by ingestion_date ───────────────────────────
    output_path = BRONZE_BASE_PATH
    (
        df_bronze
        .write
        .mode("overwrite")
        .partitionBy("ingestion_date")
        .parquet(output_path)
    )

    final_count = df_bronze.count()
    print(f"[Bronze] Records written to bronze zone: {final_count:,}")
    print(f"[Bronze] Output path: {output_path}/ingestion_date={date_str}/")

    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="TeleFlow Bronze Ingestion")
    parser.add_argument("--date", required=True, help="Processing date YYYY-MM-DD")
    args = parser.parse_args()

    # Validate date format
    try:
        datetime.strptime(args.date, "%Y-%m-%d")
    except ValueError:
        print(f"ERROR: Invalid date format '{args.date}'. Expected YYYY-MM-DD.")
        sys.exit(1)

    run(args.date)
