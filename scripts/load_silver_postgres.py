"""
TeleFlow — Silver → Postgres Loader
Reads the Spark silver Parquet partition for a given date
and bulk-loads it into PostgreSQL for dbt consumption.

Usage:
    python scripts/load_silver_postgres.py --date 2024-01-01
"""

import argparse
import os
from datetime import datetime
from pathlib import Path

import pandas as pd
import psycopg2
from psycopg2 import sql
from psycopg2.extras import execute_values

# ── Config ─────────────────────────────────────────────────────────────────────
SILVER_BASE_PATH = Path("/opt/airflow/data/silver")

DB_CONFIG = {
    "host":     os.getenv("POSTGRES_HOST",     "postgres"),
    "port":     int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname":   os.getenv("POSTGRES_DB",       "teleflow_db"),
    "user":     os.getenv("POSTGRES_USER",     "teleflow"),
    "password": os.getenv("POSTGRES_PASSWORD", "teleflow123"),
}

TARGET_SCHEMA = "silver"
TARGET_TABLE  = "cdr_silver"

CREATE_TABLE_SQL = f"""
CREATE SCHEMA IF NOT EXISTS {TARGET_SCHEMA};

CREATE TABLE IF NOT EXISTS {TARGET_SCHEMA}.{TARGET_TABLE} (
    cdr_id                  TEXT        NOT NULL,
    caller_msisdn           TEXT        NOT NULL,
    callee_msisdn           TEXT        NOT NULL,
    call_start_ts           TIMESTAMP,
    duration_seconds        INTEGER,
    call_type               TEXT,
    cell_tower_id           TEXT,
    roaming_flag            INTEGER,
    call_status             TEXT,
    call_hour               INTEGER,
    caller_operator         TEXT,
    city                    TEXT,
    call_category           TEXT,
    ingestion_date          TEXT        NOT NULL,
    bronze_ingested_at      TIMESTAMP,
    silver_processed_at     TIMESTAMP,
    source_file             TEXT
);
"""

COLUMNS = [
    "cdr_id", "caller_msisdn", "callee_msisdn", "call_start_ts",
    "duration_seconds", "call_type", "cell_tower_id", "roaming_flag",
    "call_status", "call_hour", "caller_operator", "city",
    "call_category", "ingestion_date", "bronze_ingested_at",
    "silver_processed_at", "source_file",
]

BATCH_SIZE = 5_000


def load_parquet(date_str: str) -> pd.DataFrame:
    partition_path = SILVER_BASE_PATH / f"ingestion_date={date_str}"
    if not partition_path.exists():
        raise FileNotFoundError(f"Silver partition not found: {partition_path}")

    parquet_files = list(partition_path.glob("*.parquet"))
    if not parquet_files:
        raise FileNotFoundError(f"No parquet files in: {partition_path}")

    dfs = [pd.read_parquet(f) for f in parquet_files]
    df = pd.concat(dfs, ignore_index=True)
    print(f"[Loader] Loaded {len(df):,} rows from {len(parquet_files)} parquet file(s)")
    return df


def upsert_to_postgres(df: pd.DataFrame, date_str: str):
    conn = psycopg2.connect(**DB_CONFIG)
    conn.autocommit = False
    cur = conn.cursor()

    try:
        # Ensure schema + table exist
        cur.execute(CREATE_TABLE_SQL)

        # Delete existing rows for this partition (idempotent reload)
        cur.execute(
            f"DELETE FROM {TARGET_SCHEMA}.{TARGET_TABLE} WHERE ingestion_date = %s",
            (date_str,)
        )
        deleted = cur.rowcount
        print(f"[Loader] Deleted {deleted:,} existing rows for date={date_str}")

        # Normalise DataFrame columns
        available = [c for c in COLUMNS if c in df.columns]
        df_subset = df[available].copy()
        df_subset = df_subset.where(pd.notna(df_subset), None)   # NaN → None

        rows = [tuple(row) for row in df_subset.itertuples(index=False)]

        col_list = sql.SQL(", ").join(map(sql.Identifier, available))
        insert_sql = sql.SQL(
            "INSERT INTO {schema}.{table} ({cols}) VALUES %s"
        ).format(
            schema=sql.Identifier(TARGET_SCHEMA),
            table=sql.Identifier(TARGET_TABLE),
            cols=col_list,
        )

        # Bulk insert in batches
        total_inserted = 0
        for i in range(0, len(rows), BATCH_SIZE):
            batch = rows[i : i + BATCH_SIZE]
            execute_values(cur, insert_sql, batch, page_size=BATCH_SIZE)
            total_inserted += len(batch)

        conn.commit()
        print(f"[Loader] Inserted {total_inserted:,} rows into {TARGET_SCHEMA}.{TARGET_TABLE}")

    except Exception as e:
        conn.rollback()
        raise e
    finally:
        cur.close()
        conn.close()


def run(date_str: str):
    print(f"[Loader] Starting silver → postgres load for date: {date_str}")
    df = load_parquet(date_str)
    upsert_to_postgres(df, date_str)
    print(f"[Loader] Done.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="TeleFlow Silver → Postgres Loader")
    parser.add_argument("--date", required=True, help="Processing date YYYY-MM-DD")
    args = parser.parse_args()

    try:
        datetime.strptime(args.date, "%Y-%m-%d")
    except ValueError:
        print(f"ERROR: Invalid date format '{args.date}'.")
        raise SystemExit(1)

    run(args.date)
