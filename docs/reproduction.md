# Reproduce a pipeline run

These steps let you run the stack locally and capture real run evidence.

## Start the stack

From the repository root:

```bash
docker compose up -d --build
docker compose ps
docker compose logs -f airflow-init
```

Open the Airflow UI at `http://localhost:8080` and sign in with the local credentials set by this Compose project.

## Run the seven-day backfill

```bash
docker exec teleflow_airflow_scheduler \
  airflow dags backfill teleflow_cdr_pipeline \
  --start-date 2024-01-01 --end-date 2024-01-07
```

The generator writes 500,000 simulated records per logical date. The backfill covers seven dates. Runtime depends on your machine and Docker resources.

Catchup is off, so this backfill is the deliberate way to run history. To see the quarantine
path work, generate one day with a share of malformed rows first, then run that date:

```bash
docker exec teleflow_airflow_scheduler \
  python /opt/airflow/scripts/generate_cdr.py --date 2024-01-03 --malformed-rate 0.002
```

Those rows land in `data/quarantine/`, the `quarantine_retry` task re-checks them in the same
run, and its log ends with a `QUARANTINE_RETRY_SUMMARY` line carrying the counts.

## Capture evidence after the run finishes

- The Airflow graph for the backfill, with task states and run dates visible.
- The task logs for CDR generation, Bronze ingest, Silver transform, the Postgres loader, the quarantine retry, `dbt run`, and `dbt test`.
- The dbt test summary, including the hourly call-total and drop-rate integrity test.
- Sample output from each Gold mart, with the query and returned rows visible:

```bash
docker exec -it teleflow_postgres psql -U teleflow -d teleflow_db
```

```sql
SELECT * FROM gold.mart_user_daily_usage LIMIT 5;
SELECT * FROM gold.mart_cell_hourly_load LIMIT 5;
SELECT * FROM gold.mart_drop_rate_by_tower LIMIT 5;
SELECT * FROM gold.mart_top_routes LIMIT 5;
```

Only add screenshots or outputs here after capturing them from a successful local run.
