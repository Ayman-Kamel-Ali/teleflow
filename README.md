#  TeleFlow — CDR Analytics Pipeline

<img width="2688" height="1512" alt="Gemini_Generated_Image_3fb91ce51d153e43" src="https://github.com/user-attachments/assets/8dfd8935-ae7a-410b-a582-51879f0eb7a7" />


> **End-to-end batch data engineering project** simulating a real telecom CDR processing pipeline.  
> Stack: **Apache Spark · Apache Airflow · dbt · PostgreSQL · Docker**

---

##  Problem Statement

Telecom operators like Vodafone Egypt generate **hundreds of millions of Call Detail Records (CDRs)** every day. Raw CDRs are unusable for business decisions — they need to be ingested, cleaned, enriched, and aggregated into reliable data marts that power:

- Network Operations Center (NOC) dashboards
- QoS SLA breach detection
- Revenue assurance & fraud management
- Customer usage analytics

TeleFlow simulates 500,000 Egyptian CDR records per day over a seven-day backfill (3.5M records total).

---

##  Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                      Apache Airflow DAG                         │
│  (runs daily and supports a seven-day backfill)                 │
└──────────────────────┬──────────────────────────────────────────┘
                       │
         ┌─────────────▼─────────────┐
         │   Python CDR Generator    │  500K rows/day, realistic
         │   Egyptian MSISDN data    │  3.5M across 7 days
         └─────────────┬─────────────┘
                       │  raw CSV
         ┌─────────────▼─────────────┐
         │   Spark Bronze Job        │  Schema enforcement
         │                           │  Type casting
         │   raw CSV → Parquet       │  Audit columns
         └─────────────┬─────────────┘
                       │  partitioned Parquet
         ┌─────────────▼─────────────┐
         │   Spark Silver Job        │  Deduplication (cdr_id)
         │                           │  Null / enum validation
         │   bronze → clean Parquet  │  Operator enrichment
         │                           │  City mapping
         │                           │  Call category derivation
         └─────────────┬─────────────┘
                       │  silver Parquet → Postgres (psycopg2 loader)
         ┌─────────────▼─────────────┐
         │   dbt Gold Models         │  mart_user_daily_usage
         │                           │  mart_cell_hourly_load
         │   silver → analytics      │  mart_drop_rate_by_tower
         │   marts in Postgres       │  mart_top_routes (fraud)
         └─────────────┬─────────────┘
                       │  dbt test
         ┌─────────────▼─────────────┐
         │   dbt Schema Tests        │  not_null, unique
         │                           │  accepted_values
         └───────────────────────────┘
```

---

##  Project Structure

```
teleflow/
├── airflow/
│   └── dags/
│       └── teleflow_cdr_pipeline.py   # Main Airflow DAG
├── docs/
│   ├── reproduction.md                # Local run and evidence capture guide
│   └── teleflow_architecture.svg      # Architecture diagram used at the top
├── spark/
│   └── jobs/
│       ├── bronze_ingest.py           # Raw CSV → Bronze Parquet (quarantines bad rows)
│       ├── silver_transform.py        # Bronze → Silver (clean + enrich)
│       └── quarantine_retry.py        # Retry quarantined rows against current rules
├── dbt/
│   └── teleflow/
│       ├── dbt_project.yml
│       ├── profiles.yml
│       ├── tests/
│       │   └── mart_cell_hourly_load_integrity.sql
│       └── models/
│           ├── silver/
│           │   └── sources.yml        # Silver source definition + tests
│           └── gold/
│               ├── mart_user_daily_usage.sql
│               ├── mart_cell_hourly_load.sql
│               ├── mart_drop_rate_by_tower.sql
│               ├── mart_top_routes.sql
│               └── schema.yml         # Gold model tests
├── scripts/
│   ├── generate_cdr.py                # CDR simulator (optional malformed rows)
│   └── load_silver_postgres.py        # Parquet → Postgres loader
├── docker/
│   └── init_db.sql                    # DB + schema init
├── data/                              # Created at runtime
│   ├── raw/                           # Generated CSVs
│   ├── bronze/                        # Spark Parquet output
│   ├── silver/                        # Spark Parquet output
│   └── quarantine/                    # Malformed source rows, retry state and run audit
├── tests/
│   ├── test_pipeline_logic.py         # pytest checks for the enrichment helpers
│   ├── test_quarantine_retry.py       # pytest checks for the quarantine retry path
│   └── test_generate_cdr.py           # pytest checks for the fault injection
├── Dockerfile                         # Airflow 2.8.1 image with a Spark 3.5.1 client
├── docker-compose.yml                 # PostgreSQL, Airflow init, webserver, scheduler
└── requirements.txt                   # Pinned Python dependencies
```

---

##  Quick Start

### Prerequisites
- Docker Desktop (Windows: enable WSL2 backend)
- 8 GB RAM allocated to Docker

Pinned versions, all set in `Dockerfile`, `docker-compose.yml` and `requirements.txt`: Airflow **2.8.1** on Python 3.11 with the LocalExecutor, Spark **3.5.1**, dbt-core and dbt-postgres **1.7.0**, PostgreSQL **15**.

### 1. Clone and start the stack

```bash
git clone https://github.com/Ayman-Kamel-Ali/teleflow.git
cd teleflow

# Create data directories
mkdir -p data/raw data/bronze data/silver data/quarantine

# Start all services
docker compose up -d --build

# Watch init logs until the service setup finishes
docker compose logs -f airflow-init
```

### 2. Open Airflow UI

```
http://localhost:8080
Username: admin
Password: admin
```

### 3. Trigger the pipeline

Catchup is off, so unpausing the DAG runs only the next scheduled date. History is
replayed on purpose with a backfill:

In the Airflow UI:
- Find `teleflow_cdr_pipeline`
- Click **Trigger DAG w/ config** → set `{ "execution_date": "2024-01-01" }`
- Or use backfill to run all 7 days:

```bash
docker exec teleflow_airflow_scheduler \
  airflow dags backfill teleflow_cdr_pipeline \
  --start-date 2024-01-01 --end-date 2024-01-07
```

### 4. Query the gold marts

```bash
docker exec -it teleflow_postgres \
  psql -U teleflow -d teleflow_db
```

```sql
-- Top 10 highest-usage subscribers
SELECT caller_msisdn, caller_operator,
       total_voice_minutes, sms_count, unique_contacts
FROM gold.mart_user_daily_usage
ORDER BY total_voice_minutes DESC
LIMIT 10;

-- Towers with SLA breach
SELECT cell_tower_id, city, ingestion_date,
       voice_drop_rate_pct, sla_status
FROM gold.mart_drop_rate_by_tower
WHERE sla_status = 'SLA_BREACH'
ORDER BY voice_drop_rate_pct DESC;

-- Fraud suspects
SELECT caller_msisdn, callee_msisdn,
       total_attempts, avg_duration_seconds, fraud_flag
FROM gold.mart_top_routes
WHERE fraud_flag != 'NORMAL'
ORDER BY total_attempts DESC;
```

---

##  Gold Mart Reference

| Model | Grain | Business Use Case |
|---|---|---|
| `mart_user_daily_usage` | subscriber × day | ARPU, churn scoring, customer analytics |
| `mart_cell_hourly_load` | tower × hour × day | NOC monitoring, capacity planning |
| `mart_drop_rate_by_tower` | tower × day | QoS SLA reporting, field maintenance |
| `mart_top_routes` | caller × callee × day | Fraud detection, revenue assurance |

---

##  Data Quality

The DAG places a `dbt_test` task directly after the Gold models. It runs `dbt test` with no
model selection, so the source tests on `silver.cdr_silver` and the singular integrity test
run alongside the tests on the Gold models. Selecting `gold` alone would have skipped the
source tests. The tests themselves are defined in the dbt project:

- **`not_null`** on all primary keys and critical fields — `dbt/teleflow/models/gold/schema.yml`
- **`unique`** on `cdr_id` at the silver source — `dbt/teleflow/models/silver/sources.yml`
- **`accepted_values`** for `call_type`, `call_status`, `sla_status`, `fraud_flag` — the same two files
- a singular integrity test on `mart_cell_hourly_load` that recomputes the drop rate and checks the call counts add up — `dbt/teleflow/tests/mart_cell_hourly_load_integrity.sql`

The tests are declared in code; this repository does not contain a captured `dbt test` run.

Run the tests manually:

```bash
docker exec teleflow_airflow_scheduler \
  bash -c "cd /opt/airflow/dbt/teleflow && dbt test --profiles-dir ."
```

---

##  Quarantine Lifecycle

Bronze never drops a record it cannot parse. `spark_bronze_ingest` splits the raw CSV into
accepted rows and rejected rows, and appends the rejected ones to
`data/quarantine/ingestion_date=YYYY-MM-DD/` together with the original raw line and the
lifecycle columns below.

| Column | Meaning |
|---|---|
| `_corrupt_record` | The original raw line, so nothing is lost |
| `rejection_reason` | Why bronze rejected it at ingest (`csv_parse_error`) |
| `attempt_count` | How many retry passes have looked at this record |
| `status` | `QUARANTINED`, `ACCEPTED` or `EXHAUSTED` |
| `first_quarantined_at`, `last_attempt_at` | When it was first seen and when it was last retried |
| `last_rejection_reason` | Why the most recent retry pass still refused it |

`quarantine_retry` (`spark/jobs/quarantine_retry.py`, the Airflow task after
`load_silver_to_postgres` and before the gold models) then works that queue:

1. reads the date's quarantined raw lines with the reason each one was rejected;
2. re-parses each line, undoing batch-level damage first (byte-order mark, CRLF line
   endings, padded fields, one stray trailing delimiter), then re-validates it against the
   *current* rules. The enum sets, the duration cap and the enrichment functions are
   imported from `silver_transform`, so the retry cannot drift from the pipeline;
3. loads the records that now pass into the silver zone and reloads that date's silver
   table, so the gold models in the same run include them. Retried rows keep
   `source_file = 'quarantine_retry'`, so they stay traceable in silver;
4. rewrites the quarantine partition: a record that passes is marked `ACCEPTED`, one that
   still fails stays `QUARANTINED` with `attempt_count + 1`, and after `--max-attempts`
   (default 3) it is marked `EXHAUSTED` and left for a person to look at;
5. appends one audit record per run to `data/quarantine/_audit/retry_runs.jsonl` and prints
   a `QUARANTINE_RETRY_SUMMARY` line with the counts: rows read, unique records, accepted,
   newly accepted, still quarantined, exhausted, rejects by reason, and rows in the silver
   partition after the merge.

A retried record is only ever loaded once. Accepted rows are matched on `cdr_id` when the
silver partition is merged, and the Postgres reload replaces the whole date (delete +
insert), so running the job twice for the same date leaves the silver zone and the table
unchanged. Records that pass stay in the quarantine zone marked `ACCEPTED` instead of being
deleted, so a full rebuild of the date can pick them up again.

A normal run produces no rejects, because the generator only writes clean rows. To give the
quarantine something to work on, corrupt a share of the rows on purpose:

```bash
# 0.2% of rows malformed, mixed across the injected fault kinds
python scripts/generate_cdr.py --date 2024-01-03 --malformed-rate 0.002

# only two kinds, in equal proportion
python scripts/generate_cdr.py --date 2024-01-03 --malformed-rate 0.01 \
  --malformed-mix "extra_field:0.5,bad_integer:0.5"
```

The injection is off by default. It only emits faults the CSV reader rejects (an extra
field, a trailing comma, a non-integer duration or roaming flag, a truncated line), because
those are the rows bronze quarantines; a bad enum or timestamp is accepted by bronze and
dropped later in silver, so it would not exercise this path.

Run the retry on its own, or dry-run it to see what would pass without writing anything:

```bash
docker exec teleflow_airflow_scheduler \
  spark-submit --master local[*] /opt/airflow/spark/jobs/quarantine_retry.py --date 2024-01-03

docker exec teleflow_airflow_scheduler \
  spark-submit --master local[*] /opt/airflow/spark/jobs/quarantine_retry.py --date 2024-01-03 --dry-run
```

The retry logic is covered by `tests/test_quarantine_retry.py`: the parsing, reason codes,
record identity, attempt counting and rule wiring, plus an end-to-end run against a
temporary quarantine and silver zone that checks the second pass loads nothing twice. Like
the rest of the repository, the Docker stack and the Airflow DAG have not been run end to
end, so there is no captured retry run to point at.

Known limits: one date's quarantined records are collected on the driver, which is fine at
this volume but would need a distributed pass at real scale; and an already-accepted record
is re-checked on every run, so tightening a rule later flips it back to `QUARANTINED`
without removing the row already loaded in silver.

---

##  Key Engineering Decisions

| Decision | Rationale |
|---|---|
| Medallion architecture (Bronze/Silver/Gold) | Industry standard at telcos; easy to audit at each layer |
| Spark for Bronze/Silver | Scales to real CDR volumes (hundreds of millions); familiar to DE interviewers |
| dbt for Gold | Clear SQL lineage, built-in testing, auto-generated docs |
| Airflow with catchup disabled | Unpausing runs only the next scheduled date; a three-year catchup at 500k records a run would bury the stack. History is replayed deliberately with `airflow dags backfill` |
| Idempotent writes (overwrite by partition) | Safe to re-run; critical for production pipelines |
| Quarantine with a retry path, not a drop | A bad batch is recoverable; rejects are kept with their reason, re-validated against the current rules and retried idempotently |
| Erlang traffic metric | Shows understanding of telecom-specific KPIs |
| 3GPP voice drop rate (not overall) | Industry-standard QoS measurement, not a naive count |

---
