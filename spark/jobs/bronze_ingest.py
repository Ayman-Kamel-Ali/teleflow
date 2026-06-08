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
    TimestampType,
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
])

# ── Constants ──────────────────────────────────────────────────────────────────
RAW_BASE_PATH    = "/opt/airflow/data/raw"
BRONZE_BASE_PATH = "/opt/airflow/data/bronze"


def build_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("TeleFlow-Bronze-Ingest")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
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
        .option("mode", "PERMISSIVE")           # don't fail on bad rows
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(CDR_RAW_SCHEMA)
        .csv(input_path)
    )

    raw_count = df_raw.count()
    print(f"[Bronze] Raw records read: {raw_count:,}")

    # ── Cast & enrich ──────────────────────────────────────────────────────────
    df_bronze = (
        df_raw
        # Parse timestamp string → proper timestamp
        .withColumn(
            "call_start_ts",
            F.to_timestamp(F.col("call_start_ts"), "yyyy-MM-dd HH:mm:ss")
        )
        # Derive hour for partitioning-friendly aggregations later
        .withColumn("call_hour", F.hour(F.col("call_start_ts")))
        # Audit columns
        .withColumn("bronze_ingested_at", F.current_timestamp())
        .withColumn("source_file", F.lit(f"cdr_{date_str}.csv"))
        # Partition key
        .withColumn("ingestion_date", F.lit(date_str))
    )

    # ── Reject corrupt rows ────────────────────────────────────────────────────
    if "_corrupt_record" in df_bronze.columns:
        corrupt_count = df_bronze.filter(F.col("_corrupt_record").isNotNull()).count()
        if corrupt_count > 0:
            print(f"[Bronze] WARNING: {corrupt_count} corrupt records found — quarantined.")
        df_bronze = df_bronze.drop("_corrupt_record")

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
