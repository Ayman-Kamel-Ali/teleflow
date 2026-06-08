"""
TeleFlow — Airflow DAG
Full CDR pipeline: Generate → Bronze (Spark) → Silver (Spark) → Gold (dbt) → dbt test

Schedule: Daily at 02:00 Cairo time (handles previous day's CDR batch)
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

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
    For a daily batch pipeline, we process the previous day's data.
    In backfill mode, Airflow passes the actual logical date.
    """
    return execution_date.strftime("%Y-%m-%d")


# ── DAG definition ─────────────────────────────────────────────────────────────
with DAG(
    dag_id="teleflow_cdr_pipeline",
    default_args=DEFAULT_ARGS,
    description="TeleFlow daily CDR batch pipeline: Bronze → Silver → Gold",
    schedule_interval="0 2 * * *",         # 02:00 UTC daily
    start_date=datetime(2024, 1, 1),
    catchup=True,                           # enables backfill for all 7 days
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

    # ── Task 5: dbt run (Gold models) ─────────────────────────────────────────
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

    # ── Task 6: dbt test ──────────────────────────────────────────────────────
    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            f"cd {DBT_DIR} && "
            "dbt test "
            "--profiles-dir . "
            "--select gold "
        ),
        doc_md="""
        **dbt Tests**
        Runs schema tests: not_null, unique, accepted_values on all gold models.
        DAG fails fast if any test fails — no bad data downstream.
        """,
    )

    # ── Task 7: dbt docs generate (optional, nice for portfolio) ──────────────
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
        >> dbt_run
        >> dbt_test
        >> dbt_docs
    )
