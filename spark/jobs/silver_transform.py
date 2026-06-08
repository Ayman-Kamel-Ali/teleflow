"""
TeleFlow — Spark Silver Job
Reads bronze Parquet, applies:
  - Deduplication (cdr_id)
  - Null / validity checks
  - Operator enrichment from cell_tower_id prefix
  - Call category derivation
  - Writes clean Parquet to silver zone

Usage:
    spark-submit spark/jobs/silver_transform.py --date 2024-01-01
"""

import argparse
import sys
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ── Constants ──────────────────────────────────────────────────────────────────
BRONZE_BASE_PATH = "/opt/airflow/data/bronze"
SILVER_BASE_PATH = "/opt/airflow/data/silver"

VALID_CALL_TYPES   = {"VOICE", "SMS", "DATA"}
VALID_CALL_STATUS  = {"CONNECTED", "DROPPED", "BUSY", "NO_ANSWER"}
MAX_VOICE_DURATION = 7200   # 2 hours — anything above is suspect


def build_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("TeleFlow-Silver-Transform")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )


def enrich_operator(df):
    """Derive mobile operator from MSISDN prefix."""
    operator_map = F.when(F.col("caller_msisdn").startswith("+2010"), "Vodafone") \
                    .when(F.col("caller_msisdn").startswith("+2012"), "Orange")    \
                    .when(F.col("caller_msisdn").startswith("+2011"), "Etisalat")  \
                    .when(F.col("caller_msisdn").startswith("+2015"), "WE")        \
                    .otherwise("Unknown")
    return df.withColumn("caller_operator", operator_map)


def enrich_city(df):
    """Derive city from cell tower ID prefix."""
    city_map = F.when(F.col("cell_tower_id").startswith("CAI"), "Cairo")      \
                .when(F.col("cell_tower_id").startswith("GIZ"), "Giza")        \
                .when(F.col("cell_tower_id").startswith("ALX"), "Alexandria")  \
                .otherwise("Other")
    return df.withColumn("city", city_map)


def derive_call_category(df):
    """
    Business rule: bucket calls into revenue categories.
      - VOICE CONNECTED   → billable_voice
      - DATA              → billable_data
      - SMS CONNECTED     → billable_sms
      - DROPPED           → quality_incident
      - BUSY / NO_ANSWER  → unanswered
    """
    cat = (
        F.when(
            (F.col("call_type") == "VOICE") & (F.col("call_status") == "CONNECTED"),
            "billable_voice"
        ).when(
            F.col("call_type") == "DATA",
            "billable_data"
        ).when(
            (F.col("call_type") == "SMS") & (F.col("call_status") == "CONNECTED"),
            "billable_sms"
        ).when(
            F.col("call_status") == "DROPPED",
            "quality_incident"
        ).otherwise("unanswered")
    )
    return df.withColumn("call_category", cat)


def run(date_str: str):
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    print(f"[Silver] Processing date: {date_str}")

    # ── Read bronze partition ──────────────────────────────────────────────────
    input_path = f"{BRONZE_BASE_PATH}/ingestion_date={date_str}"
    df = spark.read.parquet(input_path)
    bronze_count = df.count()
    print(f"[Silver] Bronze records in: {bronze_count:,}")

    # ── 1. Deduplicate on cdr_id (keep first seen by call_start_ts) ───────────
    window_dedup = Window.partitionBy("cdr_id").orderBy("call_start_ts")
    df = (
        df.withColumn("_row_num", F.row_number().over(window_dedup))
          .filter(F.col("_row_num") == 1)
          .drop("_row_num")
    )
    after_dedup = df.count()
    print(f"[Silver] After dedup: {after_dedup:,}  (removed {bronze_count - after_dedup:,} duplicates)")

    # ── 2. Drop rows with null critical fields ─────────────────────────────────
    df = df.dropna(subset=["cdr_id", "caller_msisdn", "callee_msisdn", "call_start_ts"])
    after_null = df.count()
    print(f"[Silver] After null drop: {after_null:,}")

    # ── 3. Domain validation — filter invalid enums ────────────────────────────
    df = df.filter(F.col("call_type").isin(VALID_CALL_TYPES))
    df = df.filter(F.col("call_status").isin(VALID_CALL_STATUS))

    # ── 4. Cap suspiciously long durations ────────────────────────────────────
    df = df.withColumn(
        "duration_seconds",
        F.when(F.col("duration_seconds") > MAX_VOICE_DURATION, MAX_VOICE_DURATION)
         .otherwise(F.col("duration_seconds"))
    )
    # Zero out duration for non-voice / non-data
    df = df.withColumn(
        "duration_seconds",
        F.when(F.col("call_type") == "SMS", 0).otherwise(F.col("duration_seconds"))
    )

    # ── 5. Enrichments ────────────────────────────────────────────────────────
    df = enrich_operator(df)
    df = enrich_city(df)
    df = derive_call_category(df)

    # ── 6. Audit column ───────────────────────────────────────────────────────
    df = df.withColumn("silver_processed_at", F.current_timestamp())

    # ── 7. Write silver ───────────────────────────────────────────────────────
    output_path = SILVER_BASE_PATH
    (
        df.write
          .mode("overwrite")
          .partitionBy("ingestion_date")
          .parquet(output_path)
    )

    final_count = df.count()
    print(f"[Silver] Records written to silver zone: {final_count:,}")
    print(f"[Silver] Output path: {output_path}/ingestion_date={date_str}/")

    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="TeleFlow Silver Transform")
    parser.add_argument("--date", required=True, help="Processing date YYYY-MM-DD")
    args = parser.parse_args()

    try:
        datetime.strptime(args.date, "%Y-%m-%d")
    except ValueError:
        print(f"ERROR: Invalid date format '{args.date}'. Expected YYYY-MM-DD.")
        sys.exit(1)

    run(args.date)
