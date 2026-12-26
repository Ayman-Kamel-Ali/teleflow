"""
TeleFlow — Airflow DAG
Full CDR pipeline: Generate → Bronze (Spark) → Silver (Spark) → Postgres →
quarantine retry → Gold (dbt) → dbt test

Schedule: Daily at 02:00 UTC (configured by `0 2 * * *`; processes the logical date)
Catchup is off: unpausing runs the next scheduled date only. History is run on
purpose with `airflow dags backfill`, which is how the seven-day simulation is
reproduced.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

# ── Default args ───────────────────────────────────────────────────────────────
DEFAULT_ARGS = {
    "owner":            "teleflow",
    "depends_on_past":  False,
    "email_on_failure": False,
    "email_on_retry":   False,
    "retries":          1,
    "retry_delay":      timedelta(minutes=5),
}

# ── Paths (inside Docker network) ──────────────────────────────────────────────
SPARK_SUBMIT   = "spark-submit --master local[*]"
SPARK_JOBS_DIR = "/opt/airflow/spark/jobs"
DBT_DIR        = "/opt/airflow/dbt/teleflow"
SCRIPTS_DIR    = "/opt/airflow/scripts"

# ── Spark resource config ──────────────────────────────────────────────────────
SPARK_CONF = (
    "--conf spark.executor.memory=1g "
    "--conf spark.driver.memory=1g "
    "--conf spark.sql.shuffle.partitions=4"   # small data — keep partitions low
)


# ── Helper: derive processing date from execution date ─────────────────────────
def get_processing_date(execution_date) -> str:
    """
    For each DAG run, Airflow passes its logical date, including during backfills.
    """
    return execution_date.strftime("%Y-%m-%d")


# ── DAG definition ─────────────────────────────────────────────────────────────
with DAG(
    dag_id="teleflow_cdr_pipeline",
    default_args=DEFAULT_ARGS,
    description="TeleFlow daily CDR batch pipeline: Bronze → Silver → Gold",
    schedule_interval="0 2 * * *",         # 02:00 UTC daily
    # The start date stays at the first simulated day so the documented backfill
    # range is valid, but catchup is off: with catchup on, unpausing in 2026 would
    # queue three years of daily runs at 500k records each. History is run with
    # `airflow dags backfill`, see docs/reproduction.md.
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["teleflow", "cdr", "telecom"],
) as dag:

    # ── Task 1: Generate CDR data ──────────────────────────────────────────────
    generate_cdr = BashOperator(
        task_id="generate_cdr_data",
        bash_command=(
            "python {{ params.scripts_dir }}/generate_cdr.py "
            "--date {{ ds }}"               # Airflow injects YYYY-MM-DD
        ),
        params={"scripts_dir": SCRIPTS_DIR},
        doc_md="""
        **Generate CDR Data**
        Runs the Python CDR simulator to produce a daily CSV file.
        Output: `/opt/airflow/data/raw/cdr_{{ ds }}.csv`
        """,
    )

    # ── Task 2: Spark Bronze Ingest ────────────────────────────────────────────
    spark_bronze = BashOperator(
        task_id="spark_bronze_ingest",
        bash_command=(
            f"{SPARK_SUBMIT} {SPARK_CONF} "
            f"{SPARK_JOBS_DIR}/bronze_ingest.py "
            "--date {{ ds }}"
        ),
        doc_md="""
        **Spark Bronze Ingest**
        - Reads raw CSV with schema enforcement
        - Casts types, adds audit columns
        - Writes Parquet partitioned by `ingestion_date`
        """,
    )

    # ── Task 3: Spark Silver Transform ────────────────────────────────────────
    spark_silver = BashOperator(
        task_id="spark_silver_transform",
        bash_command=(
            f"{SPARK_SUBMIT} {SPARK_CONF} "
            f"{SPARK_JOBS_DIR}/silver_transform.py "
            "--date {{ ds }}"
        ),
        doc_md="""
        **Spark Silver Transform**
        - Deduplicates on cdr_id
        - Validates enums and nulls
        - Enriches with operator, city, call_category
        - Writes clean Parquet to silver zone
        """,
    )

    # ── Task 4: Load Silver → Postgres ────────────────────────────────────────
    # (Spark writes Parquet; this step uses psycopg2 to COPY into Postgres
    #  so dbt can read it. In production you'd use Spark JDBC write directly.)
    load_silver_to_postgres = BashOperator(
        task_id="load_silver_to_postgres",
        bash_command=(
            "python {{ params.scripts_dir }}/load_silver_postgres.py "
            "--date {{ ds }}"
        ),
        params={"scripts_dir": SCRIPTS_DIR},
        doc_md="""
        **Load Silver → Postgres**
        Reads the silver Parquet partition and bulk-loads into
        `silver.cdr_silver` table for dbt to consume.
        """,
    )

    # ── Task 5: Retry quarantined records ─────────────────────────────────────
    # Records bronze could not parse are kept, not dropped. This task re-checks
    # them against the current rules, loads the ones that now pass into the
    # silver zone, and leaves the rest quarantined with an attempt count.
    quarantine_retry = BashOperator(
        task_id="quarantine_retry",
        bash_command=(
            f"{SPARK_SUBMIT} {SPARK_CONF} "
            f"{SPARK_JOBS_DIR}/quarantine_retry.py "
            "--date {{ ds }}"
        ),
        doc_md="""
        **Quarantine Retry**
        - Reads the quarantined raw rows for the date, with their rejection reason
        - Re-validates them against the current rules
        - Loads the records that now pass and reloads the silver table for the date
        - Rewrites the quarantine partition with updated attempt counts
        - Idempotent: a second run for the same date loads nothing twice
        """,
    )

    # ── Task 6: dbt run (Gold models) ─────────────────────────────────────────
    dbt_run = BashOperator(
        task_id="dbt_run_gold_models",
        bash_command=(
            f"cd {DBT_DIR} && "
            "dbt run "
            "--profiles-dir . "
            "--select gold "
            "--vars '{\"processing_date\": \"{{ ds }}\"}'"
        ),
        doc_md="""
        **dbt Gold Models**
        Runs all four mart models:
        - `mart_user_daily_usage`
        - `mart_cell_hourly_load`
        - `mart_drop_rate_by_tower`
        - `mart_top_routes`
        """,
    )

    # ── Task 7: dbt test ──────────────────────────────────────────────────────
    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            f"cd {DBT_DIR} && "
            "dbt test "
            "--profiles-dir . "
        ),
        doc_md="""
        **dbt Tests**
        Runs every test in the project, with no model selection: the schema tests
        on the gold models, the source tests on `silver.cdr_silver` (including
        `unique` and `not_null` on `cdr_id`), and the singular integrity test on
        `mart_cell_hourly_load`. Selecting `gold` alone would skip the source
        tests.
        DAG fails fast if any test fails — no bad data downstream.
        """,
    )

    # ── Task 8: dbt docs generate (optional, nice for portfolio) ──────────────
    dbt_docs = BashOperator(
        task_id="dbt_generate_docs",
        bash_command=(
            f"cd {DBT_DIR} && "
            "dbt docs generate --profiles-dir ."
        ),
        doc_md="Regenerates dbt documentation site artifacts.",
    )

    # ── Pipeline dependencies ─────────────────────────────────────────────────
    (
        generate_cdr
        >> spark_bronze
        >> spark_silver
        >> load_silver_to_postgres
        >> quarantine_retry
        >> dbt_run
        >> dbt_test
        >> dbt_docs
    )
