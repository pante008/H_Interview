"""Spark Structured Streaming: Kafka -> bronze + silver state + DLQ + late quarantine.

Interview talking points covered here:
- Kafka key = flight_id, at-least-once + idempotent sinks via checkpoints
- Bad JSON / null keys -> Kafka DLQ + quarantine parquet
- Late events (event_ts older than watermark skew) -> quarantine/late
- Watermarked 5-min delay burst metrics persisted to Postgres
- Streaming silver: latest flight state by flight_id
"""

from __future__ import annotations

import argparse
import os
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession, Window, functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from skyflow.common.settings import Settings, settings as default_settings
from skyflow.spark.utils.io import with_quarantine_meta, write_jdbc, write_quarantine
from skyflow.spark.utils.spark_session import build_spark

# Parse timestamps as strings first (producer emits ISO8601), then cast.
EVENT_JSON_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("event_ts", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("flight_id", StringType(), True),
        StructField("fl_date", StringType(), True),
        StructField("op_unique_carrier", StringType(), True),
        StructField("op_carrier_fl_num", IntegerType(), True),
        StructField("origin", StringType(), True),
        StructField("dest", StringType(), True),
        StructField("dep_delay_minutes", DoubleType(), True),
        StructField("arr_delay_minutes", DoubleType(), True),
        StructField("cancellation_code", StringType(), True),
        StructField("ingest_ts", StringType(), True),
    ]
)

WATERMARK = "15 minutes"
LATE_THRESHOLD_MINUTES = 15


def parse_events(raw: DataFrame) -> DataFrame:
    """Parse Kafka value JSON; keep raw_value for DLQ on failure."""
    parsed = (
        raw.select(
            F.col("key").cast(StringType()).alias("kafka_key"),
            F.col("value").cast(StringType()).alias("raw_value"),
            F.col("timestamp").alias("kafka_ts"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
        )
        .withColumn("e", F.from_json("raw_value", EVENT_JSON_SCHEMA))
        .withColumn("event_id", F.col("e.event_id"))
        .withColumn("event_ts", F.to_timestamp("e.event_ts"))
        .withColumn("event_type", F.col("e.event_type"))
        .withColumn("flight_id", F.col("e.flight_id"))
        .withColumn("fl_date", F.col("e.fl_date"))
        .withColumn("op_unique_carrier", F.col("e.op_unique_carrier"))
        .withColumn("op_carrier_fl_num", F.col("e.op_carrier_fl_num"))
        .withColumn("origin", F.col("e.origin"))
        .withColumn("dest", F.col("e.dest"))
        .withColumn("dep_delay_minutes", F.col("e.dep_delay_minutes"))
        .withColumn("arr_delay_minutes", F.col("e.arr_delay_minutes"))
        .withColumn("cancellation_code", F.col("e.cancellation_code"))
        .withColumn("ingest_ts", F.to_timestamp("e.ingest_ts"))
        .drop("e")
    )
    return parsed


def _is_invalid(df: DataFrame) -> DataFrame:
    return df.filter(
        F.col("raw_value").isNull()
        | F.col("flight_id").isNull()
        | F.col("event_ts").isNull()
        | F.col("event_type").isNull()
        | ~F.col("event_type").isin(
            "SCHEDULED", "DEPARTED", "LANDED", "DELAYED", "CANCELLED"
        )
    )


def _is_valid(df: DataFrame) -> DataFrame:
    return df.filter(
        F.col("raw_value").isNotNull()
        & F.col("flight_id").isNotNull()
        & F.col("event_ts").isNotNull()
        & F.col("event_type").isin(
            "SCHEDULED", "DEPARTED", "LANDED", "DELAYED", "CANCELLED"
        )
    )


def _write_dlq_kafka(invalid: DataFrame, cfg: Settings) -> None:
    if invalid.rdd.isEmpty():
        return
    payload = invalid.select(
        F.col("flight_id").cast("string").alias("key"),
        F.to_json(
            F.struct(
                F.col("raw_value").alias("original_value"),
                F.lit("invalid_event").alias("error"),
                F.col("kafka_ts").cast("string").alias("kafka_ts"),
                F.current_timestamp().cast("string").alias("dlq_ts"),
            )
        ).alias("value"),
    )
    (
        payload.write.format("kafka")
        .option("kafka.bootstrap.servers", cfg.kafka_bootstrap)
        .option("topic", cfg.topic_dlq)
        .save()
    )


def _foreach_batch_bronze_silver(cfg: Settings, watermark_minutes: int):
    def _fn(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.rdd.isEmpty():
            print(f"batch={batch_id} empty")
            return

        invalid = _is_invalid(batch_df)
        valid = _is_valid(batch_df)

        if not invalid.rdd.isEmpty():
            q = with_quarantine_meta(
                invalid.select(
                    "raw_value",
                    "kafka_key",
                    "kafka_ts",
                    "flight_id",
                    "event_ts",
                    "event_type",
                ),
                "invalid_schema_or_key",
                "kafka_flight_events",
            )
            write_quarantine(q, cfg, "kafka_invalid")
            try:
                _write_dlq_kafka(invalid, cfg)
            except Exception as exc:  # noqa: BLE001
                print(f"WARN: DLQ write failed: {exc}")

        if valid.rdd.isEmpty():
            return

        # Late relative to processing time (demo-friendly late path)
        late = valid.filter(
            F.col("event_ts")
            < F.current_timestamp() - F.expr(f"INTERVAL {watermark_minutes} MINUTES")
        )
        on_time = valid.filter(
            F.col("event_ts")
            >= F.current_timestamp() - F.expr(f"INTERVAL {watermark_minutes} MINUTES")
        )

        if not late.rdd.isEmpty():
            write_quarantine(
                with_quarantine_meta(
                    late.select(
                        "event_id",
                        "flight_id",
                        "event_ts",
                        "event_type",
                        "origin",
                        "dest",
                        "kafka_ts",
                        "raw_value",
                    ),
                    "late_beyond_watermark",
                    "kafka_flight_events",
                ),
                cfg,
                "kafka_late",
            )

        # Bronze: land all valid events (including late) for completeness
        bronze = (
            valid.withColumn("event_date", F.to_date("event_ts"))
            .withColumn("event_hour", F.hour("event_ts"))
            .withColumn(
                "is_late",
                (
                    F.col("event_ts")
                    < F.current_timestamp()
                    - F.expr(f"INTERVAL {watermark_minutes} MINUTES")
                ).cast("int"),
            )
            .select(
                "event_id",
                "event_ts",
                "event_type",
                "flight_id",
                "fl_date",
                "op_unique_carrier",
                "op_carrier_fl_num",
                "origin",
                "dest",
                "dep_delay_minutes",
                "arr_delay_minutes",
                "cancellation_code",
                "ingest_ts",
                "kafka_ts",
                "is_late",
                "event_date",
                "event_hour",
            )
        )
        (
            bronze.write.mode("append")
            .partitionBy("event_date", "event_hour")
            .parquet(f"{cfg.bronze_uri}/kafka/flight_events")
        )

        # Streaming silver: latest state per flight_id (micro-batch overwrite merge)
        w_flight = Window.partitionBy("flight_id").orderBy(F.col("event_ts").desc())
        latest = (
            on_time.withColumn("rn", F.row_number().over(w_flight))
            .filter(F.col("rn") == 1)
            .drop("rn")
            .withColumn("loaded_at", F.lit(datetime.now(timezone.utc)).cast("timestamp"))
            .select(
                "flight_id",
                "event_ts",
                "event_type",
                "fl_date",
                "op_unique_carrier",
                "op_carrier_fl_num",
                "origin",
                "dest",
                "dep_delay_minutes",
                "arr_delay_minutes",
                "cancellation_code",
                "loaded_at",
            )
        )

        silver_path = f"{cfg.silver_uri}/flight_events_latest"
        tmp_path = f"{cfg.silver_uri}/flight_events_latest__tmp"
        spark: SparkSession = batch_df.sparkSession

        # Materialize existing snapshot BEFORE overwrite (avoid read/write race on same path)
        try:
            existing = spark.read.parquet(silver_path).cache()
            _ = existing.count()
            merged = (
                existing.unionByName(latest, allowMissingColumns=True)
                .withColumn("rn", F.row_number().over(w_flight))
                .filter(F.col("rn") == 1)
                .drop("rn")
            )
        except Exception:
            existing = None
            merged = latest

        merged = merged.cache()
        _ = merged.count()
        if existing is not None:
            existing.unpersist()

        # Write to temp, then atomically swap directories on local FS
        merged.write.mode("overwrite").parquet(tmp_path)
        import shutil
        from pathlib import Path

        final_dir = Path(silver_path)
        tmp_dir = Path(tmp_path)
        backup_dir = Path(f"{silver_path}__old")
        if backup_dir.exists():
            shutil.rmtree(backup_dir)
        if final_dir.exists():
            final_dir.rename(backup_dir)
        tmp_dir.rename(final_dir)
        if backup_dir.exists():
            shutil.rmtree(backup_dir)
        merged.unpersist()

        write_pg = os.getenv("WRITE_POSTGRES", "true").lower() == "true"
        if write_pg:
            try:
                # Re-read swapped snapshot for JDBC publish
                snap = spark.read.parquet(silver_path)
                write_jdbc(snap, cfg, "gold.flight_events_latest")
            except Exception as exc:  # noqa: BLE001
                print(f"WARN: silver jdbc failed: {exc}")

        print(
            f"batch={batch_id} valid={valid.count()} invalid={invalid.count()} "
            f"late={late.count()}"
        )

    return _fn


def _foreach_batch_metrics(cfg: Settings):
    def _fn(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.rdd.isEmpty():
            return
        flat = (
            batch_df.withColumn("window_start", F.col("window.start"))
            .withColumn("window_end", F.col("window.end"))
            .drop("window")
            .withColumn("computed_at", F.current_timestamp())
        )
        path = f"{cfg.gold_uri}/agg_delay_burst_5m"
        flat.write.mode("append").parquet(path)
        if os.getenv("WRITE_POSTGRES", "true").lower() == "true":
            try:
                write_jdbc(flat, cfg, "gold.agg_delay_burst_5m", mode="append")
            except Exception as exc:  # noqa: BLE001
                print(f"WARN: metrics jdbc failed: {exc}")
        print(f"metrics batch={batch_id} rows={flat.count()}")

    return _fn


def run(cfg: Settings | None = None, trigger_seconds: int = 30) -> None:
    cfg = cfg or default_settings
    spark = build_spark(
        "skyflow-stream-flight-events",
        cfg,
        extra_packages=[
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
            "org.postgresql:postgresql:42.7.3",
        ]
        + (
            [
                "org.apache.hadoop:hadoop-aws:3.3.4",
                "com.amazonaws:aws-java-sdk-bundle:1.12.262",
            ]
            if cfg.storage_backend == "s3"
            else []
        ),
    )
    spark.sparkContext.setLogLevel("WARN")

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.kafka_bootstrap)
        .option("subscribe", cfg.topic_flight_events)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    events = parse_events(raw)

    queries = []
    queries.append(
        events.writeStream.outputMode("append")
        .foreachBatch(_foreach_batch_bronze_silver(cfg, LATE_THRESHOLD_MINUTES))
        .option("checkpointLocation", f"{cfg.spark_checkpoint_path}/bronze_silver")
        .trigger(processingTime=f"{trigger_seconds} seconds")
        .start()
    )

    delayed = (
        _is_valid(events)
        .withWatermark("event_ts", WATERMARK)
        .filter(F.col("event_type").isin("DELAYED", "CANCELLED"))
        .groupBy(F.window("event_ts", "5 minutes"), "origin", "event_type")
        .count()
    )

    queries.append(
        delayed.writeStream.outputMode("update")
        .foreachBatch(_foreach_batch_metrics(cfg))
        .option("checkpointLocation", f"{cfg.spark_checkpoint_path}/metrics")
        .trigger(processingTime=f"{trigger_seconds} seconds")
        .start()
    )

    # Keep a console view for live demos
    queries.append(
        delayed.writeStream.outputMode("update")
        .format("console")
        .option("truncate", "false")
        .option("checkpointLocation", f"{cfg.spark_checkpoint_path}/metrics_console")
        .trigger(processingTime=f"{trigger_seconds} seconds")
        .start()
    )

    print(
        f"Streaming started ({len(queries)} queries): "
        "bronze/silver foreachBatch + watermarked metrics + console."
    )
    spark.streams.awaitAnyTermination()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--trigger-seconds", type=int, default=30)
    args = parser.parse_args()
    run(trigger_seconds=args.trigger_seconds)


if __name__ == "__main__":
    main()
