"""Shared flight schemas (BTS-shaped + streaming events)."""

from __future__ import annotations

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# Historical BTS On-Time Performance (subset of official columns)
BTS_FLIGHT_SCHEMA = StructType(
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

# Near-real-time flight lifecycle events (Kafka value JSON)
FLIGHT_EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("event_ts", TimestampType(), False),
        StructField("event_type", StringType(), False),  # SCHEDULED|DEPARTED|LANDED|DELAYED|CANCELLED
        StructField("flight_id", StringType(), False),
        StructField("fl_date", StringType(), False),
        StructField("op_unique_carrier", StringType(), False),
        StructField("op_carrier_fl_num", IntegerType(), False),
        StructField("origin", StringType(), False),
        StructField("dest", StringType(), False),
        StructField("dep_delay_minutes", DoubleType(), True),
        StructField("arr_delay_minutes", DoubleType(), True),
        StructField("cancellation_code", StringType(), True),
        StructField("ingest_ts", TimestampType(), False),
    ]
)

SILVER_FLIGHT_SCHEMA = StructType(
    [
        StructField("flight_sk", StringType(), False),
        StructField("fl_date", StringType(), False),
        StructField("carrier_code", StringType(), False),
        StructField("flight_number", IntegerType(), False),
        StructField("origin_airport", StringType(), False),
        StructField("dest_airport", StringType(), False),
        StructField("dep_delay_minutes", DoubleType(), True),
        StructField("arr_delay_minutes", DoubleType(), True),
        StructField("is_cancelled", IntegerType(), False),
        StructField("is_diverted", IntegerType(), False),
        StructField("is_delayed_15", IntegerType(), False),
        StructField("distance_miles", DoubleType(), True),
        StructField("carrier_delay", DoubleType(), True),
        StructField("weather_delay", DoubleType(), True),
        StructField("nas_delay", DoubleType(), True),
        StructField("security_delay", DoubleType(), True),
        StructField("late_aircraft_delay", DoubleType(), True),
        StructField("source_system", StringType(), False),
        StructField("loaded_at", TimestampType(), False),
    ]
)
