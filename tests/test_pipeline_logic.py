import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType

from spark.jobs.bronze_ingest import split_corrupt_records, write_quarantine
from spark.jobs.silver_transform import derive_call_category, enrich_city, enrich_operator


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("teleflow-tests")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_operator_city_and_call_category_enrichment(spark):
    schema = StructType(
        [
            StructField("caller_msisdn", StringType(), True),
            StructField("cell_tower_id", StringType(), True),
            StructField("call_type", StringType(), True),
            StructField("call_status", StringType(), True),
        ]
    )
    rows = [
        ("+201012345678", "CAI-MAADI-001", "VOICE", "CONNECTED"),
        ("+201212345678", "GIZ-HARAM-001", "SMS", "DROPPED"),
        ("+201512345678", "ALX-SMOUHA-001", "DATA", "BUSY"),
    ]
    result = (
        spark.createDataFrame(rows, schema)
        .transform(enrich_operator)
        .transform(enrich_city)
        .transform(derive_call_category)
        .select("caller_operator", "city", "call_category")
        .collect()
    )

    assert [tuple(row) for row in result] == [
        ("Vodafone", "Cairo", "billable_voice"),
        ("Orange", "Giza", "quality_incident"),
        ("WE", "Alexandria", "billable_data"),
    ]


def test_corrupt_records_are_separated_and_written(spark, tmp_path):
    schema = StructType(
        [
            StructField("cdr_id", StringType(), True),
            StructField("_corrupt_record", StringType(), True),
        ]
    )
    raw_line = "cdr-bad,+2010,not-an-integer"
    raw = spark.createDataFrame(
        [("cdr-good", None), (None, raw_line)], schema
    )

    accepted, rejected = split_corrupt_records(raw)
    accepted_rows = accepted.collect()
    rejected_rows = rejected.select("_corrupt_record").collect()

    assert accepted.columns == ["cdr_id"]
    assert [row.cdr_id for row in accepted_rows] == ["cdr-good"]
    assert [row._corrupt_record for row in rejected_rows] == [raw_line]

    write_quarantine(rejected, "2024-01-03", output_path=tmp_path)
    stored = spark.read.parquet(str(tmp_path)).collect()
    assert [(row._corrupt_record, row.ingestion_date.isoformat()) for row in stored] == [
        (raw_line, "2024-01-03")
    ]
