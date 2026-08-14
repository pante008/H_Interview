"""Bronze batch: land BTS CSV into immutable parquet partitions (+ quarantine)."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone

from pyspark.sql import functions as F

from skyflow.common.settings import Settings, settings as default_settings
from skyflow.models.schemas import BTS_FLIGHT_SCHEMA
from skyflow.spark.utils.bts_normalize import BTS_COLUMN_MAP, SKYFLOW_COLUMNS
from skyflow.spark.utils.io import (
    filter_year_month,
    with_quarantine_meta,
    write_partitioned_overwrite,
    write_quarantine,
)
from skyflow.spark.utils.spark_session import build_spark


def _normalize_headers(df):
    """Map UPPERCASE BTS headers (or mixed) onto SkyFlow lowercase names."""
    out = df
    for c in df.columns:
        key = c.strip().strip('"')
        upper = key.upper()
        if upper in BTS_COLUMN_MAP:
            dst = BTS_COLUMN_MAP[upper]
        elif key.lower() in SKYFLOW_COLUMNS:
            dst = key.lower()
        else:
            continue
        if c != dst:
            out = out.withColumnRenamed(c, dst)
    return out


def run(
    input_path: str,
    cfg: Settings | None = None,
    year: int | None = None,
    month: int | None = None,
) -> str:
    cfg = cfg or default_settings
    spark = build_spark("skyflow-bronze-bts", cfg)

    raw = spark.read.option("header", True).option("inferSchema", False).csv(input_path)
    raw = _normalize_headers(raw)

    for col in SKYFLOW_COLUMNS:
        if col not in raw.columns:
            raw = raw.withColumn(col, F.lit(None).cast("string"))

    selected = raw.select(*SKYFLOW_COLUMNS)
    key_ok = (
        F.col("fl_date").isNotNull()
        & F.col("op_unique_carrier").isNotNull()
        & F.col("op_carrier_fl_num").isNotNull()
        & F.col("origin").isNotNull()
        & F.col("dest").isNotNull()
        & F.col("year").isNotNull()
        & F.col("month").isNotNull()
    )
    bad = selected.filter(~key_ok)
    good = selected.filter(key_ok)

    if not bad.rdd.isEmpty():
        write_quarantine(
            with_quarantine_meta(bad, "missing_natural_key", "bts_csv"),
            cfg,
            "bts_ingest",
        )

    casted = good
    for field in BTS_FLIGHT_SCHEMA.fields:
        casted = casted.withColumn(field.name, F.col(field.name).cast(field.dataType))

    df = (
        casted.withColumn("ingest_ts", F.lit(datetime.now(timezone.utc)).cast("timestamp"))
        .withColumn("source_file", F.lit(input_path))
        .withColumn("year", F.col("year").cast("int"))
        .withColumn("month", F.col("month").cast("int"))
    )
    df = filter_year_month(df, year, month)

    out = f"{cfg.bronze_uri}/bts/flights"
    write_partitioned_overwrite(df, out, ["year", "month"])
    print(f"Bronze write complete -> {out} (year={year} month={month})")
    return out


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--input",
        default="/opt/skyflow/data/sample/bts_flights_sample.csv",
    )
    parser.add_argument("--year", type=int, default=None)
    parser.add_argument("--month", type=int, default=None)
    args = parser.parse_args()
    run(args.input, year=args.year, month=args.month)


if __name__ == "__main__":
    main()
