"""Tests for the CDR generator's fault injection (scripts/generate_cdr.py).

The injection is off by default. These tests cover the mix parsing and each
corruption, and one test proves that the rows it injects are the rows bronze
actually quarantines, which is the whole point of the option.
"""

from datetime import datetime

import pytest

from scripts import generate_cdr

HEADER = [
    "cdr_id",
    "caller_msisdn",
    "callee_msisdn",
    "call_start_ts",
    "duration_seconds",
    "call_type",
    "cell_tower_id",
    "roaming_flag",
    "call_status",
    "ingestion_date",
]


def test_malformed_mix_parses_weights():
    weights = generate_cdr.parse_malformed_mix("extra_field:2,bad_integer:1")

    assert weights == {"extra_field": 2.0, "bad_integer": 1.0}


def test_default_mix_is_all_known_kinds():
    weights = generate_cdr.parse_malformed_mix(generate_cdr.DEFAULT_MALFORMED_MIX)

    assert set(weights) == set(generate_cdr.MALFORMED_KINDS)


@pytest.mark.parametrize(
    "spec",
    ["", "extra_field", "nonsense:1", "extra_field:0", "extra_field:-1"],
)
def test_malformed_mix_rejects_bad_input(spec):
    with pytest.raises(ValueError):
        generate_cdr.parse_malformed_mix(spec)


def test_each_kind_produces_a_rejected_line():
    clean = [str(value) for value in (
        "cdr-1", "+201012345678", "+201212345678", "2024-01-03 10:00:00",
        120, "VOICE", "CAI-MAADI-001", 0, "CONNECTED", "2024-01-03",
    )]

    extra = generate_cdr.corrupt_row(clean, "extra_field").split(",")
    assert len(extra) == 11

    trailing = generate_cdr.corrupt_row(clean, "trailing_comma")
    assert trailing.endswith(",")
    assert len(trailing.split(",")) == 11

    bad_integer = generate_cdr.corrupt_row(clean, "bad_integer").split(",")
    assert bad_integer[generate_cdr.DURATION_INDEX] == "not_a_number"

    bad_flag = generate_cdr.corrupt_row(clean, "bad_flag").split(",")
    assert bad_flag[generate_cdr.ROAMING_INDEX] == "yes"

    short = generate_cdr.corrupt_row(clean, "short_line").split(",")
    assert len(short) == 5


def test_corruption_refuses_values_it_cannot_join():
    with pytest.raises(ValueError):
        generate_cdr.corrupt_row(["a,b"] + ["x"] * 9, "extra_field")


def test_unknown_kind_is_rejected():
    with pytest.raises(ValueError):
        generate_cdr.corrupt_row(["x"] * 10, "melted")


def test_injected_rows_are_the_rows_bronze_quarantines(tmp_path):
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    from spark.jobs.bronze_ingest import CDR_RAW_SCHEMA, split_corrupt_records

    rows = generate_cdr.generate_day(datetime(2024, 1, 3), 7)
    clean_lines = [",".join(str(row[name]) for name in HEADER) for row in rows[:2]]
    corrupt_lines = [
        generate_cdr.corrupt_row([str(row[name]) for name in HEADER], kind)
        for row, kind in zip(rows[2:], generate_cdr.MALFORMED_KINDS)
    ]
    assert len(corrupt_lines) == len(generate_cdr.MALFORMED_KINDS)

    path = str(tmp_path / "cdr_2024-01-03.csv")
    with open(path, "w", encoding="utf-8") as handle:
        handle.write(",".join(HEADER) + "\n")
        for line in clean_lines + corrupt_lines:
            handle.write(line + "\n")

    spark = (
        SparkSession.builder.master("local[1]")
        .appName("teleflow-generator-test")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        raw = (
            spark.read.option("header", "true")
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_corrupt_record")
            .schema(CDR_RAW_SCHEMA)
            .csv(path)
        )
        accepted, rejected = split_corrupt_records(raw)

        # Count these with collect(), not count(): Spark prunes every column for
        # count(), the CSV reader then skips the corrupt-record detection, and a
        # bad row is counted as accepted.
        accepted_rows = accepted.collect()
        rejected_rows = rejected.collect()

        assert len(accepted_rows) == len(clean_lines)
        assert sorted(row["_corrupt_record"] for row in rejected_rows) == sorted(corrupt_lines)
    finally:
        spark.stop()
