"""Silver transform + SCD2 as-of join."""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from skyflow.spark.jobs.silver_flights import transform_bts

BTS = StructType(
    [
        StructField("year", IntegerType(), False),
        StructField("month", IntegerType(), False),
        StructField("day_of_month", IntegerType(), False),
        StructField("fl_date", StringType(), False),
        StructField("op_unique_carrier", StringType(), False),
        StructField("op_carrier_fl_num", IntegerType(), False),
        StructField("origin", StringType(), False),
        StructField("dest", StringType(), False),
        StructField("crs_dep_time", IntegerType(), True),
        StructField("dep_time", IntegerType(), True),
        StructField("dep_delay", DoubleType(), True),
        StructField("taxi_out", DoubleType(), True),
        StructField("taxi_in", DoubleType(), True),
        StructField("crs_arr_time", IntegerType(), True),
        StructField("arr_time", IntegerType(), True),
        StructField("arr_delay", DoubleType(), True),
        StructField("cancelled", DoubleType(), True),
        StructField("cancellation_code", StringType(), True),
        StructField("diverted", DoubleType(), True),
        StructField("crs_elapsed_time", DoubleType(), True),
        StructField("actual_elapsed_time", DoubleType(), True),
        StructField("air_time", DoubleType(), True),
        StructField("distance", DoubleType(), True),
        StructField("carrier_delay", DoubleType(), True),
        StructField("weather_delay", DoubleType(), True),
        StructField("nas_delay", DoubleType(), True),
        StructField("security_delay", DoubleType(), True),
        StructField("late_aircraft_delay", DoubleType(), True),
    ]
)


def _row(**overrides):
    base = {
        "year": 2024,
        "month": 1,
        "day_of_month": 2,
        "fl_date": "2024-01-02",
        "op_unique_carrier": "DL",
        "op_carrier_fl_num": 100,
        "origin": "ATL",
        "dest": "JFK",
        "crs_dep_time": 800,
        "dep_time": 830,
        "dep_delay": 30.0,
        "taxi_out": None,
        "taxi_in": None,
        "crs_arr_time": 1100,
        "arr_time": 1130,
        "arr_delay": 30.0,
        "cancelled": 0.0,
        "cancellation_code": None,
        "diverted": 0.0,
        "crs_elapsed_time": None,
        "actual_elapsed_time": None,
        "air_time": None,
        "distance": 760.0,
        "carrier_delay": 30.0,
        "weather_delay": 0.0,
        "nas_delay": 0.0,
        "security_delay": 0.0,
        "late_aircraft_delay": 0.0,
    }
    base.update(overrides)
    return tuple(base[f.name] for f in BTS.fields)


def test_transform_dedupes_and_flags_delay():
    spark = (
        SparkSession.builder.master("local[1]")
        .appName("test-silver")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    df = spark.createDataFrame([_row(), _row()], schema=BTS)
    out = transform_bts(df).collect()
    assert len(out) == 1
    assert out[0].is_delayed_15 == 1
    assert out[0].flight_sk.startswith("2024-01-02|DL|100|ATL|JFK")
    spark.stop()
