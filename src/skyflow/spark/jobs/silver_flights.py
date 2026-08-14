"""Silver batch: conform BTS bronze + dims/weather into analytic flight grain."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone

from pyspark.sql import DataFrame, functions as F, Window

from skyflow.common.settings import Settings, settings as default_settings
from skyflow.spark.utils.io import (
    filter_year_month,
    with_quarantine_meta,
    write_partitioned_overwrite,
    write_quarantine,
)
from skyflow.spark.utils.spark_session import build_spark


def transform_bts(df: DataFrame) -> DataFrame:
    flight_sk = F.concat_ws(
        "|",
        F.col("fl_date"),
        F.col("op_unique_carrier"),
        F.col("op_carrier_fl_num").cast("string"),
        F.col("origin"),
        F.col("dest"),
    )
    return (
        df.withColumn("flight_sk", flight_sk)
        .withColumn("carrier_code", F.col("op_unique_carrier"))
        .withColumn("flight_number", F.col("op_carrier_fl_num"))
        .withColumn("origin_airport", F.col("origin"))
        .withColumn("dest_airport", F.col("dest"))
        .withColumn("dep_delay_minutes", F.col("dep_delay"))
        .withColumn("arr_delay_minutes", F.col("arr_delay"))
        .withColumn("is_cancelled", F.when(F.col("cancelled") >= 1, 1).otherwise(0))
        .withColumn("is_diverted", F.when(F.col("diverted") >= 1, 1).otherwise(0))
        .withColumn(
            "is_delayed_15",
            F.when((F.col("arr_delay") > 15) & (F.col("cancelled") < 1), 1).otherwise(0),
        )
        .withColumn("distance_miles", F.col("distance"))
        .withColumn("source_system", F.lit("BTS"))
        .withColumn("loaded_at", F.lit(datetime.now(timezone.utc)).cast("timestamp"))
        .dropDuplicates(["flight_sk"])
        .select(
            "flight_sk",
            "fl_date",
            "carrier_code",
            "flight_number",
            "origin_airport",
            "dest_airport",
            "dep_delay_minutes",
            "arr_delay_minutes",
            "is_cancelled",
            "is_diverted",
            "is_delayed_15",
            "distance_miles",
            "carrier_delay",
            "weather_delay",
            "nas_delay",
            "security_delay",
            "late_aircraft_delay",
            "source_system",
            "loaded_at",
            "year",
            "month",
            "crs_dep_time",
        )
    )


def _load_optional_csv(spark, path: str):
    try:
        return spark.read.option("header", True).option("inferSchema", True).csv(path)
    except Exception as exc:  # noqa: BLE001
        print(f"WARN: could not load {path}: {exc}")
        return None


def enrich_with_dims(spark, flights: DataFrame, cfg: Settings) -> DataFrame:
    """SCD2 carrier as-of fl_date + origin airport attrs + origin-hour weather."""
    sample = f"{cfg.local_data_root.rstrip('/')}/sample"
    airports = _load_optional_csv(spark, f"{sample}/dim_airport.csv")
    carriers = _load_optional_csv(spark, f"{sample}/dim_carrier_scd2.csv")
    weather = _load_optional_csv(spark, f"{sample}/weather_hourly.csv")

    out = flights.withColumn("fl_date_d", F.to_date("fl_date"))

    if airports is not None:
        a = airports.select(
            F.col("airport_iata").alias("origin_airport"),
            F.col("airport_name").alias("origin_airport_name"),
            F.col("city").alias("origin_city"),
            F.col("state").alias("origin_state"),
            F.col("timezone").alias("origin_tz"),
        )
        out = out.join(a, on="origin_airport", how="left")

    if carriers is not None:
        c = carriers.select(
            "carrier_code",
            F.col("carrier_name"),
            F.col("alliance"),
            F.to_date("valid_from").alias("valid_from"),
            F.to_date("valid_to").alias("valid_to"),
        )
        out = (
            out.join(c, on="carrier_code", how="left")
            .filter(
                (F.col("valid_from").isNull())
                | (
                    (F.col("fl_date_d") >= F.col("valid_from"))
                    & (F.col("fl_date_d") <= F.col("valid_to"))
                )
            )
            .drop("valid_from", "valid_to")
        )

    if weather is not None:
        w = (
            weather.withColumn("obs_ts_ts", F.to_timestamp("obs_ts"))
            .withColumn("w_date", F.to_date("obs_ts_ts"))
            .withColumn("w_hour", F.hour("obs_ts_ts"))
            .select(
                F.col("airport_iata").alias("wx_airport"),
                "w_date",
                "w_hour",
                "temp_c",
                "wind_kts",
                "visibility_miles",
                "precip_mm",
                "weather_severity",
            )
        )
        out = out.withColumn(
            "dep_hour",
            F.when(
                F.col("crs_dep_time").isNotNull(),
                (F.col("crs_dep_time") / 100).cast("int"),
            ).otherwise(F.lit(12)),
        )
        out = (
            out.join(
                w,
                (F.col("origin_airport") == F.col("wx_airport"))
                & (F.col("fl_date_d") == F.col("w_date"))
                & (F.col("dep_hour") == F.col("w_hour")),
                how="left",
            )
            .drop("wx_airport", "w_date", "w_hour", "dep_hour")
        )
    else:
        out = out.withColumn("weather_severity", F.lit(None).cast("string"))

    # Prefer first match if join fan-out (defensive)
    w = Window.partitionBy("flight_sk").orderBy(F.col("loaded_at").desc())
    out = out.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")

    return out.drop("fl_date_d", "crs_dep_time")


def run(
    cfg: Settings | None = None,
    year: int | None = None,
    month: int | None = None,
) -> str:
    cfg = cfg or default_settings
    spark = build_spark("skyflow-silver-flights", cfg)
    bronze = spark.read.parquet(f"{cfg.bronze_uri}/bts/flights")
    bronze = filter_year_month(bronze, year, month)

    silver = transform_bts(bronze)

    # Quarantine impossible delay magnitudes (data contract)
    delay_ok = (
        (F.col("dep_delay_minutes").isNull() | (F.abs("dep_delay_minutes") < 2000))
        & (F.col("arr_delay_minutes").isNull() | (F.abs("arr_delay_minutes") < 2000))
    )
    bad = silver.filter(~delay_ok)
    good = silver.filter(delay_ok)
    if not bad.rdd.isEmpty():
        write_quarantine(
            with_quarantine_meta(bad, "delay_out_of_range", "silver_flights"),
            cfg,
            "silver_flights",
        )

    enriched = enrich_with_dims(spark, good, cfg)
    # Ensure weather_severity exists even if enrich skipped weather
    if "weather_severity" not in enriched.columns:
        enriched = enriched.withColumn("weather_severity", F.lit(None).cast("string"))

    out = f"{cfg.silver_uri}/flights"
    write_partitioned_overwrite(enriched, out, ["year", "month"])
    print(f"Silver write complete -> {out}")
    return out


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--year", type=int, default=None)
    parser.add_argument("--month", type=int, default=None)
    args = parser.parse_args()
    run(year=args.year, month=args.month)


if __name__ == "__main__":
    main()
