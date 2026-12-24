#  TeleFlow — CDR Analytics Pipeline

![TeleFlow architecture: Python CDR generator to Spark bronze to Spark silver to PostgreSQL to dbt gold marts, orchestrated by Apache Airflow and run with Docker](docs/teleflow_architecture.svg)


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
│       ├── bronze_ingest.py           # Raw CSV → Bronze Parquet
│       └── silver_transform.py        # Bronze → Silver (clean + enrich)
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
│   ├── generate_cdr.py                # CDR simulator
│   └── load_silver_postgres.py        # Parquet → Postgres loader
├── docker/
│   └── init_db.sql                    # DB + schema init
├── data/                              # Created at runtime
│   ├── raw/                           # Generated CSVs
│   ├── bronze/                        # Spark Parquet output
│   ├── silver/                        # Spark Parquet output
│   └── quarantine/                    # Malformed source rows from Bronze
├── tests/
│   └── test_pipeline_logic.py         # pytest checks for the enrichment helpers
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

The DAG places a `dbt_test` task directly after the Gold models, and the tests themselves are defined in the dbt project:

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

##  Key Engineering Decisions

| Decision | Rationale |
|---|---|
| Medallion architecture (Bronze/Silver/Gold) | Industry standard at telcos; easy to audit at each layer |
| Spark for Bronze/Silver | Scales to real CDR volumes (hundreds of millions); familiar to DE interviewers |
| dbt for Gold | Clear SQL lineage, built-in testing, auto-generated docs |
| Airflow with catchup=True | Realistic batch pipeline; supports backfill for historical CDR loads |
| Idempotent writes (overwrite by partition) | Safe to re-run; critical for production pipelines |
| Erlang traffic metric | Shows understanding of telecom-specific KPIs |
| 3GPP voice drop rate (not overall) | Industry-standard QoS measurement, not a naive count |

---
