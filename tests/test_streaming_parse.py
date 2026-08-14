"""Streaming parse helpers."""

from __future__ import annotations

import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BinaryType, IntegerType, LongType, StructField, StructType

from skyflow.spark.jobs.streaming_flight_events import parse_events


def test_parse_events_valid_json():
    spark = (
        SparkSession.builder.master("local[1]")
        .appName("test-parse")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    payload = {
        "event_id": "e1",
        "event_ts": "2024-01-02T12:00:00+00:00",
        "event_type": "DELAYED",
        "flight_id": "2024-01-02|DL|1|ATL|JFK",
        "fl_date": "2024-01-02",
        "op_unique_carrier": "DL",
        "op_carrier_fl_num": 1,
        "origin": "ATL",
        "dest": "JFK",
        "dep_delay_minutes": 20.0,
        "arr_delay_minutes": 25.0,
        "cancellation_code": None,
        "ingest_ts": "2024-01-02T12:00:01+00:00",
    }
    schema = StructType(
        [
            StructField("key", BinaryType(), True),
            StructField("value", BinaryType(), True),
            StructField("partition", IntegerType(), True),
            StructField("offset", LongType(), True),
        ]
    )
    raw = spark.createDataFrame(
        [(b"k", json.dumps(payload).encode(), 0, 1)],
        schema=schema,
    ).withColumn("timestamp", F.current_timestamp())
    out = parse_events(raw).collect()[0]
    assert out.flight_id == payload["flight_id"]
    assert out.event_type == "DELAYED"
    assert out.origin == "ATL"
    spark.stop()
