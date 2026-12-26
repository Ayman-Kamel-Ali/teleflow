"""Tests for the quarantine retry job (spark/jobs/quarantine_retry.py).

The parsing and validation core is plain Python, so most of these run without a
Spark session. The end-to-end test drives the real job against a temporary
quarantine and silver zone; it needs pyspark and is skipped without it.
"""

import json
import os

import pytest

from spark.jobs import quarantine_retry as qr

DATE = "2024-01-03"

RULES = qr.ValidationRules(
    valid_call_types=frozenset({"VOICE", "SMS", "DATA"}),
    valid_call_status=frozenset({"CONNECTED", "DROPPED", "BUSY", "NO_ANSWER"}),
    max_voice_duration=7200,
)

GOOD_LINE = (
    "cdr-1,+201012345678,+201212345678,2024-01-03 10:00:00,120,VOICE,"
    "CAI-MAADI-001,0,CONNECTED,2024-01-03"
)


# ── Normalisation ─────────────────────────────────────────────────────────────
def test_normalize_strips_bom_padding_and_carriage_return():
    dirty = "\ufeff  " + GOOD_LINE + " \r\n"
    assert qr.normalize_raw_line(dirty) == GOOD_LINE


def test_normalize_drops_one_trailing_empty_column():
    # The classic bad batch: every line exported with a trailing comma.
    assert qr.normalize_raw_line(GOOD_LINE + ",") == GOOD_LINE


def test_normalize_keeps_a_line_that_is_only_padding_empty():
    assert qr.normalize_raw_line("   ") == ""


# ── Re-validation ─────────────────────────────────────────────────────────────
def test_clean_line_is_accepted():
    outcome = qr.revalidate_line(GOOD_LINE, DATE, RULES)

    assert outcome.accepted
    assert outcome.reason is None
    assert outcome.fields == {
        "cdr_id": "cdr-1",
        "caller_msisdn": "+201012345678",
        "callee_msisdn": "+201212345678",
        "call_start_ts": "2024-01-03 10:00:00",
        "duration_seconds": 120,
        "call_type": "VOICE",
        "cell_tower_id": "CAI-MAADI-001",
        "roaming_flag": 0,
        "call_status": "CONNECTED",
        "ingestion_date": DATE,
    }


def test_padded_line_is_recovered():
    padded = "  cdr-1 , +201012345678 , +201212345678 ,2024-01-03 10:00:00 ,120, VOICE ,CAI-MAADI-001,0, CONNECTED ,2024-01-03 "
    outcome = qr.revalidate_line(padded, DATE, RULES)

    assert outcome.accepted
    assert outcome.fields["call_type"] == "VOICE"
    assert outcome.fields["caller_msisdn"] == "+201012345678"


def test_sms_duration_is_zeroed_and_long_duration_is_capped():
    sms = GOOD_LINE.replace(",120,VOICE,", ",900,SMS,")
    assert qr.revalidate_line(sms, DATE, RULES).fields["duration_seconds"] == 0

    long_voice = GOOD_LINE.replace(",120,VOICE,", ",99999,VOICE,")
    assert qr.revalidate_line(long_voice, DATE, RULES).fields["duration_seconds"] == 7200


@pytest.mark.parametrize(
    "line, reason",
    [
        ("", qr.REASON_EMPTY_LINE),
        ("   ", qr.REASON_EMPTY_LINE),
        ("cdr-1,+201012345678,2024-01-03 10:00:00", qr.REASON_FIELD_COUNT),
        (GOOD_LINE.replace(",120,", ",abc,"), qr.REASON_INVALID_INTEGER),
        (GOOD_LINE.replace("cdr-1,", ",", 1), qr.REASON_MISSING_REQUIRED),
        (GOOD_LINE.replace("2024-01-03 10:00:00", "03/01/2024 10:00"), qr.REASON_INVALID_TIMESTAMP),
        (GOOD_LINE.replace(",VOICE,", ",VIDEO,"), qr.REASON_INVALID_CALL_TYPE),
        (GOOD_LINE.replace(",CONNECTED,", ",MAYBE,"), qr.REASON_INVALID_CALL_STATUS),
    ],
)
def test_rejection_reasons(line, reason):
    outcome = qr.revalidate_line(line, DATE, RULES)

    assert not outcome.accepted
    assert outcome.reason == reason
    assert outcome.fields is None


def test_rejection_reason_records_which_field_failed():
    outcome = qr.revalidate_line(GOOD_LINE.replace(",120,", ",abc,"), DATE, RULES)

    assert outcome.detail == "duration_seconds"


# ── Record identity and lifecycle ─────────────────────────────────────────────
def test_record_key_is_stable_across_whitespace_and_per_date():
    first = qr.revalidate_line(GOOD_LINE, DATE, RULES).record_key
    again = qr.revalidate_line("  " + GOOD_LINE + "\r\n", DATE, RULES).record_key
    other_day = qr.revalidate_line(GOOD_LINE, "2024-01-04", RULES).record_key

    assert first == again
    assert first != other_day
    assert len(first) == 64


def test_attempt_state_counts_up_and_exhausts():
    assert qr.next_attempt_state(0, 3, accepted=False) == (qr.STATUS_QUARANTINED, 1)
    assert qr.next_attempt_state(1, 3, accepted=False) == (qr.STATUS_QUARANTINED, 2)
    assert qr.next_attempt_state(2, 3, accepted=False) == (qr.STATUS_EXHAUSTED, 3)
    assert qr.next_attempt_state(9, 3, accepted=False) == (qr.STATUS_EXHAUSTED, 10)


def test_attempt_state_marks_a_recovered_record_accepted():
    assert qr.next_attempt_state(0, 3, accepted=True) == (qr.STATUS_ACCEPTED, 1)
    assert qr.next_attempt_state(2, 3, accepted=True) == (qr.STATUS_ACCEPTED, 3)


def test_summary_carries_the_counts_the_run_is_audited_on():
    summary = qr.build_summary(
        ingestion_date=DATE,
        rows_read=10,
        unique_records=8,
        accepted_total=3,
        accepted_new=2,
        still_quarantined=4,
        exhausted=1,
        reasons={qr.REASON_INVALID_CALL_TYPE: 4, qr.REASON_FIELD_COUNT: 1},
        silver_rows_after_merge=500,
        postgres_reloaded=True,
        dry_run=False,
        max_attempts=3,
    )

    assert summary["ingestion_date"] == DATE
    assert summary["accepted_new"] == 2
    assert summary["rejected_by_reason"] == {
        qr.REASON_FIELD_COUNT: 1,
        qr.REASON_INVALID_CALL_TYPE: 4,
    }
    assert json.loads(json.dumps(summary)) == summary


# ── Wiring to the rest of the pipeline ────────────────────────────────────────
def test_rules_are_read_from_the_silver_job():
    pytest.importorskip("pyspark")
    from spark.jobs import silver_transform

    rules = qr.load_rules()

    assert rules.valid_call_types == frozenset(silver_transform.VALID_CALL_TYPES)
    assert rules.valid_call_status == frozenset(silver_transform.VALID_CALL_STATUS)
    assert rules.max_voice_duration == silver_transform.MAX_VOICE_DURATION


def test_raw_layout_matches_the_bronze_schema():
    pytest.importorskip("pyspark")
    from spark.jobs.bronze_ingest import CDR_RAW_SCHEMA

    qr.assert_matches_bronze_schema()
    assert tuple(f.name for f in CDR_RAW_SCHEMA if f.name != "_corrupt_record") == qr.FIELD_NAMES


def test_bronze_quarantine_constants_match_the_retry():
    pytest.importorskip("pyspark")
    from spark.jobs import bronze_ingest

    assert bronze_ingest.QUARANTINE_REASON_CSV_PARSE == qr.REASON_CSV_PARSE_ERROR
    assert bronze_ingest.QUARANTINE_STATUS_PENDING == qr.STATUS_QUARANTINED


# ── End to end against a real quarantine zone ─────────────────────────────────
def _write_bronze_quarantine(spark, corrupt_lines, quarantine_path):
    from pyspark.sql.types import StructField, StructType

    from spark.jobs.bronze_ingest import CDR_RAW_SCHEMA, split_corrupt_records, write_quarantine

    # The CSV reader fills every column of a corrupt row with nulls, including
    # the ones the schema marks non-nullable, so the test frame has to allow it.
    nullable_schema = StructType(
        [StructField(field.name, field.dataType, True) for field in CDR_RAW_SCHEMA]
    )
    rows = [tuple([None] * 10 + [line]) for line in corrupt_lines]
    raw = spark.createDataFrame(rows, schema=nullable_schema)
    accepted, rejected = split_corrupt_records(raw)
    assert accepted.count() == 0
    write_quarantine(rejected, DATE, output_path=quarantine_path)


def _read_partition(path):
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.master("local[1]")
        .appName("teleflow-quarantine-test")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    frame = spark.read.option("mergeSchema", "true").parquet(path)
    rows = [row.asDict() for row in frame.collect()]
    spark.stop()
    return rows


def test_retry_loads_recovered_records_once_and_counts_attempts(tmp_path):
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    quarantine_path = str(tmp_path / "quarantine")
    silver_path = str(tmp_path / "silver")

    corrupt_lines = [
        GOOD_LINE + ",",                                             # bad batch: trailing comma
        GOOD_LINE.replace(",120,", ",abc,"),                         # genuinely broken field
        "cdr-3,+201012345678,2024-01-03 10:00:00",                   # truncated line
    ]

    spark = (
        SparkSession.builder.master("local[1]")
        .appName("teleflow-quarantine-seed")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    _write_bronze_quarantine(spark, corrupt_lines, quarantine_path)
    spark.stop()

    first = qr.run(
        DATE,
        reload_pg=False,
        quarantine_base_path=quarantine_path,
        silver_base_path=silver_path,
    )

    assert first["rows_read"] == 3
    assert first["unique_records"] == 3
    assert first["accepted_total"] == 1
    assert first["accepted_new"] == 1
    assert first["still_quarantined"] == 2
    assert first["rejected_by_reason"] == {
        qr.REASON_FIELD_COUNT: 1,
        qr.REASON_INVALID_INTEGER: 1,
    }

    silver_rows = _read_partition(os.path.join(silver_path, f"ingestion_date={DATE}"))
    assert len(silver_rows) == 1
    recovered = silver_rows[0]
    assert recovered["cdr_id"] == "cdr-1"
    assert recovered["source_file"] == qr.SOURCE_FILE_TAG
    assert recovered["caller_operator"] == "Vodafone"
    assert recovered["city"] == "Cairo"
    assert recovered["call_category"] == "billable_voice"
    assert recovered["call_hour"] == 10

    quarantine_rows = {
        row["_corrupt_record"]: row
        for row in _read_partition(os.path.join(quarantine_path, f"ingestion_date={DATE}"))
    }
    recovered_row = quarantine_rows[GOOD_LINE + ","]
    assert recovered_row["status"] == qr.STATUS_ACCEPTED
    assert recovered_row["attempt_count"] == 1
    assert recovered_row["rejection_reason"] == qr.REASON_CSV_PARSE_ERROR
    assert recovered_row["last_rejection_reason"] is None

    broken_row = quarantine_rows[GOOD_LINE.replace(",120,", ",abc,")]
    assert broken_row["status"] == qr.STATUS_QUARANTINED
    assert broken_row["attempt_count"] == 1
    assert broken_row["last_rejection_reason"] == qr.REASON_INVALID_INTEGER
    assert broken_row["last_attempt_at"] is not None

    # Second run: nothing new is loaded and the attempt count goes up.
    second = qr.run(
        DATE,
        reload_pg=False,
        quarantine_base_path=quarantine_path,
        silver_base_path=silver_path,
    )

    assert second["accepted_total"] == 1
    assert second["accepted_new"] == 0
    assert len(_read_partition(os.path.join(silver_path, f"ingestion_date={DATE}"))) == 1

    quarantine_rows = {
        row["_corrupt_record"]: row
        for row in _read_partition(os.path.join(quarantine_path, f"ingestion_date={DATE}"))
    }
    assert len(quarantine_rows) == 3
    assert quarantine_rows[GOOD_LINE + ","]["attempt_count"] == 2
    assert quarantine_rows[GOOD_LINE.replace(",120,", ",abc,")]["attempt_count"] == 2

    # Third run: the records that keep failing are marked exhausted.
    third = qr.run(
        DATE,
        max_attempts=3,
        reload_pg=False,
        quarantine_base_path=quarantine_path,
        silver_base_path=silver_path,
    )

    assert third["exhausted"] == 2
    assert third["still_quarantined"] == 0
    quarantine_rows = {
        row["_corrupt_record"]: row
        for row in _read_partition(os.path.join(quarantine_path, f"ingestion_date={DATE}"))
    }
    assert quarantine_rows[GOOD_LINE.replace(",120,", ",abc,")]["status"] == qr.STATUS_EXHAUSTED

    # Every run left one audit record.
    with open(os.path.join(quarantine_path, "_audit", qr.AUDIT_LOG_NAME), encoding="utf-8") as handle:
        audit = [json.loads(line) for line in handle if line.strip()]
    assert [record["accepted_new"] for record in audit] == [1, 0, 0]
    assert audit[2]["exhausted"] == 2


def test_dry_run_reports_without_writing(tmp_path):
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    quarantine_path = str(tmp_path / "quarantine")
    silver_path = str(tmp_path / "silver")

    spark = (
        SparkSession.builder.master("local[1]")
        .appName("teleflow-quarantine-dry-run")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    _write_bronze_quarantine(spark, [GOOD_LINE + ","], quarantine_path)
    spark.stop()

    summary = qr.run(
        DATE,
        dry_run=True,
        reload_pg=False,
        quarantine_base_path=quarantine_path,
        silver_base_path=silver_path,
    )

    assert summary["accepted_total"] == 1
    assert summary["accepted_new"] == 1
    assert summary["dry_run"] is True
    assert not os.path.isdir(os.path.join(silver_path, f"ingestion_date={DATE}"))

    quarantine_rows = _read_partition(os.path.join(quarantine_path, f"ingestion_date={DATE}"))
    assert [row["attempt_count"] for row in quarantine_rows] == [0]
    assert [row["status"] for row in quarantine_rows] == [qr.STATUS_QUARANTINED]


def test_missing_partition_is_a_no_op(tmp_path):
    pytest.importorskip("pyspark")

    summary = qr.run(
        DATE,
        reload_pg=False,
        quarantine_base_path=str(tmp_path / "quarantine"),
        silver_base_path=str(tmp_path / "silver"),
    )

    assert summary["rows_read"] == 0
    assert summary["accepted_total"] == 0
