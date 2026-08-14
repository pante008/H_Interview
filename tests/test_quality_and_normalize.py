"""BTS header normalization + quality helpers."""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from skyflow.quality.checks import assert_all_passed, check_silver_flights
from skyflow.spark.utils.bts_normalize import BTS_COLUMN_MAP, SKYFLOW_COLUMNS

SCHEMA = StructType(
    [
        StructField("flight_sk", StringType(), True),
        StructField("origin_airport", StringType(), True),
        StructField("is_cancelled", IntegerType(), False),
        StructField("arr_delay_minutes", DoubleType(), True),
    ]
)


def test_bts_column_map_covers_skyflow_schema():
    assert set(BTS_COLUMN_MAP.values()) == set(SKYFLOW_COLUMNS)
    assert "FL_DATE" in BTS_COLUMN_MAP
    assert BTS_COLUMN_MAP["OP_UNIQUE_CARRIER"] == "op_unique_carrier"


def test_quality_gate_passes_clean_silver():
    spark = (
        SparkSession.builder.master("local[1]")
        .appName("test-dq")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    df = spark.createDataFrame(
        [("a", "ATL", 0, 5.0), ("b", "JFK", 0, 10.0)],
        schema=SCHEMA,
    )
    results = check_silver_flights(df)
    assert_all_passed(results)
    spark.stop()


def test_quality_gate_fails_on_null_sk():
    spark = (
        SparkSession.builder.master("local[1]")
        .appName("test-dq-fail")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    df = spark.createDataFrame(
        [(None, "ATL", 0, 1.0)],
        schema=SCHEMA,
    )
    results = check_silver_flights(df)
    try:
        assert_all_passed(results)
        raised = False
    except AssertionError:
        raised = True
    assert raised
    spark.stop()
