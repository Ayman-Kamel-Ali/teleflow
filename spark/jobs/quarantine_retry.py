"""
TeleFlow — Quarantine Retry Job

Bronze never drops a record it cannot parse: the raw line is copied to the
quarantine zone first. Nothing used to read those records back, so a row that
failed for a fixable reason (a padded column, a stray trailing delimiter, a row
rejected by an older and stricter rule) stayed lost forever.

This job closes that loop for one ingestion date:

  1. reads the quarantined raw lines, with the reason each record was rejected
     and how many retry attempts it has already had;
  2. re-parses each line and re-validates it against the *current* rules. The
     enum sets, the duration cap and the enrichment functions are imported from
     ``silver_transform``, so the retry cannot drift from the pipeline;
  3. writes the records that now pass into the silver zone and reloads the
     Postgres silver table for that date, so the gold models in the same DAG run
     pick them up;
  4. rewrites the quarantine partition with an updated attempt count, status and
     last rejection reason for the records that still fail;
  5. appends one audit record with the counts of the run.

Idempotency. A record is only ever loaded once: accepted rows are matched on
``cdr_id`` when the silver partition is merged, and the Postgres reload replaces
the whole date (delete + insert), so running this job twice for the same date
leaves the silver zone and the table unchanged. Records that pass stay in the
quarantine zone marked ``ACCEPTED`` instead of being deleted, so a full rebuild
of the date can pick them up again.

Run it on its own:

    spark-submit spark/jobs/quarantine_retry.py --date 2024-01-03
    spark-submit spark/jobs/quarantine_retry.py --date 2024-01-03 --dry-run

or as the ``quarantine_retry`` task in the Airflow DAG, right after the main
load and before the gold models are built.

The parsing and validation core of this module is plain Python and imports
nothing from Spark, so it can be tested without a Spark session.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import sys
from dataclasses import dataclass
from datetime import datetime
from typing import Dict, List, Mapping, Optional, Sequence, Tuple

# ── Locations (inside the Docker network) ─────────────────────────────────────
QUARANTINE_BASE_PATH = "/opt/airflow/data/quarantine"
SILVER_BASE_PATH = "/opt/airflow/data/silver"
AUDIT_LOG_NAME = "retry_runs.jsonl"

# ── Raw record layout ─────────────────────────────────────────────────────────
# Field order and types of the raw CDR CSV. Kept in step with
# ``bronze_ingest.CDR_RAW_SCHEMA`` by a unit test, and checked at runtime by
# ``assert_matches_bronze_schema``.
CDR_FIELD_SPECS: Tuple[Tuple[str, str], ...] = (
    ("cdr_id", "string"),
    ("caller_msisdn", "string"),
    ("callee_msisdn", "string"),
    ("call_start_ts", "string"),
    ("duration_seconds", "int"),
    ("call_type", "string"),
    ("cell_tower_id", "string"),
    ("roaming_flag", "int"),
    ("call_status", "string"),
    ("ingestion_date", "string"),
)
FIELD_NAMES: Tuple[str, ...] = tuple(name for name, _ in CDR_FIELD_SPECS)

# The fields silver refuses to work without (``silver_transform.run`` drops rows
# that are null on any of these).
REQUIRED_FIELDS: Tuple[str, ...] = (
    "cdr_id",
    "caller_msisdn",
    "callee_msisdn",
    "call_start_ts",
)

TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M:%S"          # Python strptime
SPARK_TIMESTAMP_FORMAT = "yyyy-MM-dd HH:mm:ss"    # Spark / Java datetime pattern

# ── Record lifecycle ──────────────────────────────────────────────────────────
STATUS_QUARANTINED = "QUARANTINED"
STATUS_ACCEPTED = "ACCEPTED"
STATUS_EXHAUSTED = "EXHAUSTED"
DEFAULT_MAX_ATTEMPTS = 3

# ── Rejection reasons ─────────────────────────────────────────────────────────
# Recorded by bronze when the row is first quarantined.
REASON_CSV_PARSE_ERROR = "csv_parse_error"
# Assigned by the retry when the record still does not pass.
REASON_EMPTY_LINE = "empty_line"
REASON_FIELD_COUNT = "field_count_mismatch"
REASON_INVALID_INTEGER = "invalid_integer_field"
REASON_MISSING_REQUIRED = "missing_required_field"
REASON_INVALID_TIMESTAMP = "invalid_timestamp"
REASON_INVALID_CALL_TYPE = "invalid_call_type"
REASON_INVALID_CALL_STATUS = "invalid_call_status"

# Tag written to ``source_file`` for rows that entered through the retry path,
# so a retried record stays traceable in silver.
SOURCE_FILE_TAG = "quarantine_retry"


# ── Validation rules ──────────────────────────────────────────────────────────
@dataclass(frozen=True)
class ValidationRules:
    """The current validation rules, passed in so the retry never owns a copy."""

    valid_call_types: frozenset
    valid_call_status: frozenset
    max_voice_duration: int


@dataclass(frozen=True)
class Revalidation:
    """Outcome of re-checking one quarantined raw line."""

    record_key: str
    raw_line: str
    normalized_line: str
    fields: Optional[Dict[str, object]] = None
    reason: Optional[str] = None
    detail: Optional[str] = None

    @property
    def accepted(self) -> bool:
        return self.reason is None


# ── Parsing and validation (no Spark) ─────────────────────────────────────────
def normalize_raw_line(raw_line: Optional[str]) -> str:
    """
    Undo the batch-level damage that makes a whole file unparseable.

    Strips a byte-order mark, trailing carriage returns (CRLF exports), leading
    and trailing whitespace, and one trailing empty column, the classic "every
    line got an extra comma" batch. Nothing here relaxes a validation
    rule; it only recovers the fields the rule then runs on.
    """
    if not raw_line:
        return ""

    text = raw_line.lstrip("\ufeff").rstrip("\r\n").strip()
    if not text:
        return ""

    try:
        parsed = next(csv.reader([text]), [])
    except csv.Error:
        return text

    if len(parsed) == len(CDR_FIELD_SPECS) + 1 and not parsed[-1].strip():
        text = text.rsplit(",", 1)[0].rstrip()
    return text


def record_key(normalized_line: str, ingestion_date: str) -> str:
    """
    Stable identity for a quarantined record.

    Derived from the normalized raw line and the processing date, so the same
    record gets the same key on every run even though the quarantine zone is
    append-only and bronze re-appends its rows whenever the date is re-ingested.
    """
    payload = f"{ingestion_date}\x1f{normalized_line}".encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def split_fields(normalized_line: str) -> List[str]:
    """Split one CSV line into fields, honouring quoted values."""
    return next(csv.reader([normalized_line]), [])


def parse_fields(normalized_line: str) -> Tuple[Optional[Dict[str, object]], Optional[str], Optional[str]]:
    """
    Cast a normalized line into the raw record layout.

    Returns ``(fields, reason, detail)``; ``reason`` is ``None`` when the line
    cast cleanly.
    """
    fields = split_fields(normalized_line)
    if len(fields) != len(CDR_FIELD_SPECS):
        return None, REASON_FIELD_COUNT, f"{len(fields)} fields, expected {len(CDR_FIELD_SPECS)}"

    record: Dict[str, object] = {}
    for (name, kind), value in zip(CDR_FIELD_SPECS, fields):
        text = value.strip()
        if kind == "int":
            if text == "":
                record[name] = None
                continue
            try:
                record[name] = int(text)
            except ValueError:
                return None, REASON_INVALID_INTEGER, name
        else:
            record[name] = text
    return record, None, None


def revalidate_line(raw_line: str, ingestion_date: str, rules: ValidationRules) -> Revalidation:
    """Re-check one quarantined raw line against the current rules."""
    normalized = normalize_raw_line(raw_line)
    key = record_key(normalized, ingestion_date)

    if not normalized:
        return Revalidation(key, raw_line, normalized, reason=REASON_EMPTY_LINE)

    record, reason, detail = parse_fields(normalized)
    if reason is not None:
        return Revalidation(key, raw_line, normalized, reason=reason, detail=detail)
    assert record is not None

    for name in REQUIRED_FIELDS:
        if record.get(name) in (None, ""):
            return Revalidation(key, raw_line, normalized, reason=REASON_MISSING_REQUIRED, detail=name)

    try:
        parsed_ts = datetime.strptime(str(record["call_start_ts"]), TIMESTAMP_FORMAT)
    except ValueError:
        return Revalidation(key, raw_line, normalized, reason=REASON_INVALID_TIMESTAMP, detail="call_start_ts")

    call_type = str(record["call_type"] or "")
    if call_type not in rules.valid_call_types:
        return Revalidation(key, raw_line, normalized, reason=REASON_INVALID_CALL_TYPE, detail=call_type or "null")

    call_status = str(record["call_status"] or "")
    if call_status not in rules.valid_call_status:
        return Revalidation(key, raw_line, normalized, reason=REASON_INVALID_CALL_STATUS, detail=call_status or "null")

    # Repairs the silver job already applies to records it accepts.
    duration = record.get("duration_seconds")
    if duration is not None and int(duration) > rules.max_voice_duration:
        duration = rules.max_voice_duration
    if call_type == "SMS":
        duration = 0

    accepted_fields = {
        "cdr_id": record["cdr_id"],
        "caller_msisdn": record["caller_msisdn"],
        "callee_msisdn": record["callee_msisdn"],
        "call_start_ts": parsed_ts.strftime(TIMESTAMP_FORMAT),
        "duration_seconds": duration,
        "call_type": call_type,
        "cell_tower_id": record.get("cell_tower_id"),
        "roaming_flag": record.get("roaming_flag"),
        "call_status": call_status,
        "ingestion_date": ingestion_date,
    }
    return Revalidation(key, raw_line, normalized, fields=accepted_fields)


def next_attempt_state(attempt_count: Optional[int], max_attempts: int, accepted: bool) -> Tuple[str, int]:
    """
    Work out the status and attempt count after this run.

    Every pass over a record counts as an attempt. A record that still fails is
    marked ``EXHAUSTED`` once it reaches ``max_attempts`` so a genuinely broken
    row stops being retried and stays visible in the quarantine zone.
    """
    attempts = int(attempt_count or 0) + 1
    if accepted:
        return STATUS_ACCEPTED, attempts
    if max_attempts > 0 and attempts >= max_attempts:
        return STATUS_EXHAUSTED, attempts
    return STATUS_QUARANTINED, attempts


def build_summary(
    ingestion_date: str,
    rows_read: int,
    unique_records: int,
    accepted_total: int,
    accepted_new: int,
    still_quarantined: int,
    exhausted: int,
    reasons: Mapping[str, int],
    silver_rows_after_merge: int,
    postgres_reloaded: bool,
    dry_run: bool,
    max_attempts: int,
) -> Dict[str, object]:
    """One audit record for the run."""
    return {
        "run_at": datetime.utcnow().replace(microsecond=0).isoformat() + "Z",
        "ingestion_date": ingestion_date,
        "max_attempts": max_attempts,
        "rows_read": rows_read,
        "unique_records": unique_records,
        "accepted_total": accepted_total,
        "accepted_new": accepted_new,
        "still_quarantined": still_quarantined,
        "exhausted": exhausted,
        "rejected_by_reason": dict(sorted(reasons.items())),
        "silver_rows_after_merge": silver_rows_after_merge,
        "postgres_reloaded": postgres_reloaded,
        "dry_run": dry_run,
    }


def append_audit_record(summary: Mapping[str, object], quarantine_base_path: str) -> str:
    """Append the run's counts to the audit log and return its path."""
    audit_dir = os.path.join(quarantine_base_path, "_audit")
    os.makedirs(audit_dir, exist_ok=True)
    audit_path = os.path.join(audit_dir, AUDIT_LOG_NAME)
    with open(audit_path, "a", encoding="utf-8") as handle:
        handle.write(json.dumps(summary, sort_keys=True) + "\n")
    return audit_path


# ── Spark side ────────────────────────────────────────────────────────────────
def _repo_paths() -> None:
    """
    Make ``spark.jobs.*`` and ``scripts.*`` importable when the job is launched
    with ``spark-submit spark/jobs/quarantine_retry.py``.
    """
    jobs_dir = os.path.dirname(os.path.abspath(__file__))
    repo_root = os.path.dirname(os.path.dirname(jobs_dir))
    for path in (repo_root, jobs_dir):
        if path not in sys.path:
            sys.path.insert(0, path)


def load_rules() -> ValidationRules:
    """Take the current rules from the silver job instead of copying them."""
    _repo_paths()
    from spark.jobs.silver_transform import (  # noqa: PLC0415 - late import keeps the core Spark-free
        MAX_VOICE_DURATION,
        VALID_CALL_STATUS,
        VALID_CALL_TYPES,
    )

    return ValidationRules(
        valid_call_types=frozenset(VALID_CALL_TYPES),
        valid_call_status=frozenset(VALID_CALL_STATUS),
        max_voice_duration=int(MAX_VOICE_DURATION),
    )


def build_spark():
    _repo_paths()
    from pyspark.sql import SparkSession  # noqa: PLC0415

    return (
        SparkSession.builder
        .appName("TeleFlow-Quarantine-Retry")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )


def assert_matches_bronze_schema() -> None:
    """Fail loudly if the raw layout drifts from the bronze reader's schema."""
    _repo_paths()
    from spark.jobs.bronze_ingest import CDR_RAW_SCHEMA  # noqa: PLC0415

    bronze_fields = [field.name for field in CDR_RAW_SCHEMA if field.name != "_corrupt_record"]
    if tuple(bronze_fields) != FIELD_NAMES:
        raise ValueError(
            "quarantine_retry.CDR_FIELD_SPECS no longer matches bronze_ingest.CDR_RAW_SCHEMA: "
            f"{FIELD_NAMES} != {tuple(bronze_fields)}"
        )


def read_quarantine(spark, ingestion_date: str, quarantine_base_path: str = QUARANTINE_BASE_PATH):
    """Read one date's quarantine partition, or ``None`` when it is empty."""
    from pyspark.sql import functions as F  # noqa: PLC0415

    partition_path = os.path.join(quarantine_base_path, f"ingestion_date={ingestion_date}")
    if not os.path.isdir(partition_path):
        return None

    try:
        df = spark.read.option("mergeSchema", "true").parquet(partition_path)
    except Exception:  # an empty partition directory has no parquet footer
        return None
    if "_corrupt_record" not in df.columns:
        raise ValueError(f"quarantine partition has no _corrupt_record column: {partition_path}")

    # A partition column is not stored inside the parquet files.
    if "ingestion_date" not in df.columns:
        df = df.withColumn("ingestion_date", F.lit(ingestion_date))

    lifecycle = {
        "attempt_count": F.lit(0).cast("int"),
        "status": F.lit(STATUS_QUARANTINED),
        "rejection_reason": F.lit(REASON_CSV_PARSE_ERROR),
        "first_quarantined_at": F.lit(None).cast("timestamp"),
        "last_attempt_at": F.lit(None).cast("timestamp"),
        "last_rejection_reason": F.lit(None).cast("string"),
    }
    for column, default in lifecycle.items():
        if column not in df.columns:
            df = df.withColumn(column, default)
    return df


def dedupe_quarantine(df, ingestion_date: str):
    """
    Collapse the duplicates bronze leaves behind when a date is re-ingested,
    keeping the row that has been retried most.
    """
    from pyspark.sql import Window  # noqa: PLC0415
    from pyspark.sql import functions as F  # noqa: PLC0415
    from pyspark.sql.types import StringType  # noqa: PLC0415

    key_udf = F.udf(lambda line: record_key(normalize_raw_line(line), ingestion_date), StringType())
    df = df.withColumn("record_key", key_udf(F.col("_corrupt_record")))

    window = Window.partitionBy("record_key").orderBy(
        F.col("attempt_count").desc_nulls_last(),
        F.col("first_quarantined_at").asc_nulls_last(),
    )
    return (
        df.withColumn("_row_number", F.row_number().over(window))
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )


def _accepted_schema():
    from pyspark.sql.types import IntegerType, StringType, StructField, StructType  # noqa: PLC0415

    types = {"string": StringType(), "int": IntegerType()}
    return StructType([StructField(name, types[kind], True) for name, kind in CDR_FIELD_SPECS])


def build_silver_rows(spark, accepted_rows: Sequence[Mapping[str, object]], ingestion_date: str, rules: ValidationRules):
    """
    Turn accepted raw records into silver-shaped rows.

    The casts, enrichments and repairs are the pipeline's own: the bronze
    timestamp parse, ``silver_transform``'s enrichment functions, and the same
    duration repairs silver applies to every record it accepts.
    """
    _repo_paths()
    from pyspark.sql import functions as F  # noqa: PLC0415
    from spark.jobs.silver_transform import (  # noqa: PLC0415
        derive_call_category,
        enrich_city,
        enrich_operator,
    )

    df = spark.createDataFrame(list(accepted_rows), schema=_accepted_schema())

    # Same casting and audit columns as the bronze job.
    df = (
        df.withColumn("call_start_ts", F.to_timestamp(F.col("call_start_ts"), SPARK_TIMESTAMP_FORMAT))
        .withColumn("call_hour", F.hour(F.col("call_start_ts")))
        .withColumn("bronze_ingested_at", F.current_timestamp())
        .withColumn("source_file", F.lit(SOURCE_FILE_TAG))
        .withColumn("ingestion_date", F.lit(ingestion_date))
    )

    # Same repairs and enrichments as the silver job.
    df = df.withColumn(
        "duration_seconds",
        F.when(F.col("duration_seconds") > rules.max_voice_duration, rules.max_voice_duration)
        .otherwise(F.col("duration_seconds")),
    )
    df = df.withColumn(
        "duration_seconds",
        F.when(F.col("call_type") == "SMS", 0).otherwise(F.col("duration_seconds")),
    )
    df = enrich_operator(df)
    df = enrich_city(df)
    df = derive_call_category(df)
    return df.withColumn("silver_processed_at", F.current_timestamp())


def merge_into_silver(spark, new_rows, ingestion_date: str, silver_base_path: str = SILVER_BASE_PATH) -> int:
    """
    Add the retried rows to the date's silver partition without disturbing what
    is already there, and return the row count of the partition afterwards.

    Existing rows win on a ``cdr_id`` collision, so the merge is idempotent.
    """
    from pyspark.sql import Window  # noqa: PLC0415
    from pyspark.sql import functions as F  # noqa: PLC0415

    partition_path = os.path.join(silver_base_path, f"ingestion_date={ingestion_date}")
    if os.path.isdir(partition_path):
        existing = spark.read.option("mergeSchema", "true").parquet(partition_path)
        if "ingestion_date" not in existing.columns:
            existing = existing.withColumn("ingestion_date", F.lit(ingestion_date))
        combined = existing.unionByName(new_rows, allowMissingColumns=True)
    else:
        combined = new_rows

    combined = combined.withColumn(
        "_existing_first",
        F.when(F.col("source_file") == SOURCE_FILE_TAG, F.lit(1)).otherwise(F.lit(0)),
    )
    window = Window.partitionBy("cdr_id").orderBy(F.col("_existing_first").asc())
    combined = (
        combined.withColumn("_row_number", F.row_number().over(window))
        .filter(F.col("_row_number") == 1)
        .drop("_row_number", "_existing_first")
    )

    # The partition is about to be overwritten from the same path it is read
    # from, so materialise it first.
    combined = combined.persist()
    row_count = combined.count()
    (
        combined.write
        .mode("overwrite")
        .partitionBy("ingestion_date")
        .parquet(silver_base_path)
    )
    combined.unpersist()
    return row_count


def rewrite_quarantine(base, state_rows: Sequence[Mapping[str, object]], ingestion_date: str,
                       quarantine_base_path: str = QUARANTINE_BASE_PATH) -> None:
    """Rewrite the date's quarantine partition with the new lifecycle state."""
    _repo_paths()
    from pyspark.sql.types import (  # noqa: PLC0415
        IntegerType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    schema = StructType([
        StructField("record_key", StringType(), False),
        StructField("attempt_count", IntegerType(), True),
        StructField("status", StringType(), True),
        StructField("last_attempt_at", TimestampType(), True),
        StructField("last_rejection_reason", StringType(), True),
    ])

    state_df = base.sparkSession.createDataFrame(list(state_rows), schema=schema)
    lifecycle = ["attempt_count", "status", "last_attempt_at", "last_rejection_reason"]
    trimmed = base.drop(*[column for column in lifecycle if column in base.columns])

    (
        trimmed.join(state_df, on="record_key", how="left")
        .write
        .mode("overwrite")
        .partitionBy("ingestion_date")
        .parquet(quarantine_base_path)
    )


def reload_postgres(ingestion_date: str) -> int:
    """Reload the date's silver table from the zone with the existing loader."""
    _repo_paths()
    from scripts.load_silver_postgres import load_parquet, upsert_to_postgres  # noqa: PLC0415

    frame = load_parquet(ingestion_date)
    upsert_to_postgres(frame, ingestion_date)
    return len(frame)


# ── Job ───────────────────────────────────────────────────────────────────────
def run(
    ingestion_date: str,
    max_attempts: int = DEFAULT_MAX_ATTEMPTS,
    dry_run: bool = False,
    reload_pg: bool = True,
    quarantine_base_path: str = QUARANTINE_BASE_PATH,
    silver_base_path: str = SILVER_BASE_PATH,
    write_audit: bool = True,
) -> Dict[str, object]:
    """Retry one date's quarantined records and return the run summary."""
    assert_matches_bronze_schema()
    rules = load_rules()
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    print(f"[Quarantine retry] Processing date: {ingestion_date}")
    summary = build_summary(
        ingestion_date=ingestion_date,
        rows_read=0,
        unique_records=0,
        accepted_total=0,
        accepted_new=0,
        still_quarantined=0,
        exhausted=0,
        reasons={},
        silver_rows_after_merge=0,
        postgres_reloaded=False,
        dry_run=dry_run,
        max_attempts=max_attempts,
    )

    quarantine = read_quarantine(spark, ingestion_date, quarantine_base_path)
    if quarantine is None:
        print(f"[Quarantine retry] No quarantine partition for {ingestion_date}: nothing to retry.")
        if write_audit:
            append_audit_record(summary, quarantine_base_path)
        print("QUARANTINE_RETRY_SUMMARY " + json.dumps(summary, sort_keys=True))
        spark.stop()
        return summary

    base = dedupe_quarantine(quarantine, ingestion_date).persist()
    rows_read = quarantine.count()
    unique_records = base.count()
    print(f"[Quarantine retry] Quarantined rows: {rows_read:,} ({unique_records:,} unique)")

    records = base.select("record_key", "_corrupt_record", "attempt_count", "status").collect()

    accepted_rows: List[Dict[str, object]] = []
    state_rows: List[Dict[str, object]] = []
    reasons: Dict[str, int] = {}
    accepted_total = accepted_new = still_quarantined = exhausted = 0
    attempted_at = datetime.utcnow().replace(microsecond=0)

    for record in records:
        previous_status = record["status"] or STATUS_QUARANTINED
        outcome = revalidate_line(record["_corrupt_record"] or "", ingestion_date, rules)
        status, attempts = next_attempt_state(record["attempt_count"], max_attempts, outcome.accepted)

        if outcome.accepted:
            accepted_total += 1
            if previous_status != STATUS_ACCEPTED:
                accepted_new += 1
            if outcome.fields is not None:
                accepted_rows.append(outcome.fields)
        else:
            reasons[outcome.reason] = reasons.get(outcome.reason, 0) + 1
            if status == STATUS_EXHAUSTED:
                exhausted += 1
            else:
                still_quarantined += 1

        state_rows.append({
            "record_key": record["record_key"],
            "attempt_count": attempts,
            "status": status,
            "last_attempt_at": attempted_at,
            "last_rejection_reason": outcome.reason,
        })

    print(
        f"[Quarantine retry] Accepted: {accepted_total:,} ({accepted_new:,} new)  "
        f"still quarantined: {still_quarantined:,}  exhausted: {exhausted:,}"
    )
    for reason, count in sorted(reasons.items()):
        print(f"[Quarantine retry]   rejected ({reason}): {count:,}")

    silver_rows = 0
    postgres_reloaded = False
    if accepted_rows and not dry_run:
        new_rows = build_silver_rows(spark, accepted_rows, ingestion_date, rules)
        silver_rows = merge_into_silver(spark, new_rows, ingestion_date, silver_base_path)
        print(f"[Quarantine retry] Silver partition now holds {silver_rows:,} rows for {ingestion_date}")
    elif accepted_rows:
        print(f"[Quarantine retry] Dry run: {len(accepted_rows):,} records would be loaded, nothing written.")

    if dry_run:
        print("[Quarantine retry] Dry run: quarantine partition left untouched.")
    else:
        rewrite_quarantine(base, state_rows, ingestion_date, quarantine_base_path)
        print("[Quarantine retry] Quarantine partition rewritten with updated attempt counts.")

    if reload_pg and accepted_rows and not dry_run:
        loaded = reload_postgres(ingestion_date)
        postgres_reloaded = True
        print(f"[Quarantine retry] Postgres silver table reloaded for {ingestion_date}: {loaded:,} rows")
    elif reload_pg:
        print("[Quarantine retry] Postgres reload skipped: no accepted records.")

    base.unpersist()

    summary = build_summary(
        ingestion_date=ingestion_date,
        rows_read=rows_read,
        unique_records=unique_records,
        accepted_total=accepted_total,
        accepted_new=accepted_new,
        still_quarantined=still_quarantined,
        exhausted=exhausted,
        reasons=reasons,
        silver_rows_after_merge=silver_rows,
        postgres_reloaded=postgres_reloaded,
        dry_run=dry_run,
        max_attempts=max_attempts,
    )
    if write_audit:
        audit_path = append_audit_record(summary, quarantine_base_path)
        print(f"[Quarantine retry] Audit record appended to {audit_path}")
    print("QUARANTINE_RETRY_SUMMARY " + json.dumps(summary, sort_keys=True))

    spark.stop()
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="TeleFlow quarantine retry")
    parser.add_argument("--date", required=True, help="Ingestion date to retry YYYY-MM-DD")
    parser.add_argument(
        "--max-attempts",
        type=int,
        default=DEFAULT_MAX_ATTEMPTS,
        help=f"Attempts before a record is marked EXHAUSTED (default {DEFAULT_MAX_ATTEMPTS})",
    )
    parser.add_argument("--dry-run", action="store_true", help="Report what would pass, write nothing")
    parser.add_argument(
        "--skip-postgres-reload",
        action="store_true",
        help="Write the silver zone but leave the Postgres silver table alone",
    )
    parser.add_argument("--quarantine-path", default=QUARANTINE_BASE_PATH, help=argparse.SUPPRESS)
    parser.add_argument("--silver-path", default=SILVER_BASE_PATH, help=argparse.SUPPRESS)
    args = parser.parse_args()

    try:
        datetime.strptime(args.date, "%Y-%m-%d")
    except ValueError:
        print(f"ERROR: Invalid date format '{args.date}'. Expected YYYY-MM-DD.")
        sys.exit(1)

    if args.max_attempts < 1:
        print("ERROR: --max-attempts must be at least 1.")
        sys.exit(1)

    run(
        args.date,
        max_attempts=args.max_attempts,
        dry_run=args.dry_run,
        reload_pg=not args.skip_postgres_reload,
        quarantine_base_path=args.quarantine_path,
        silver_base_path=args.silver_path,
    )
