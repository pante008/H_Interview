"""Gold batch: fact + route reliability + delay-cause + weather marts."""

from __future__ import annotations

import argparse
import os

from pyspark.sql import functions as F

from skyflow.common.settings import Settings, settings as default_settings
from skyflow.spark.utils.io import filter_year_month, write_jdbc
from skyflow.spark.utils.spark_session import build_spark


def run(
    cfg: Settings | None = None,
    year: int | None = None,
    month: int | None = None,
) -> None:
    cfg = cfg or default_settings
    spark = build_spark("skyflow-gold-marts", cfg)
    write_postgres = os.getenv("WRITE_POSTGRES", "true").lower() == "true"

    silver = spark.read.parquet(f"{cfg.silver_uri}/flights")
    silver = filter_year_month(silver, year, month)

    fact_cols = [
        "flight_sk",
        F.to_date("fl_date").alias("fl_date"),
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
    ]
    optional = [
        "origin_airport_name",
        "origin_city",
        "origin_state",
        "carrier_name",
        "alliance",
        "weather_severity",
        "temp_c",
        "wind_kts",
        "precip_mm",
    ]
    for c in optional:
        if c in silver.columns:
            fact_cols.append(c)

    fact = silver.select(*fact_cols)

    gold_path = f"{cfg.gold_uri}/fact_flight_operations"
    fact.write.mode("overwrite").parquet(gold_path)

    route = (
        fact.groupBy("fl_date", "origin_airport", "dest_airport", "carrier_code")
        .agg(
            F.count("*").alias("flights"),
            F.sum("is_cancelled").alias("cancelled_flights"),
            F.sum("is_delayed_15").alias("delayed_15_flights"),
            F.avg("arr_delay_minutes").alias("avg_arr_delay"),
        )
        .withColumn(
            "pct_on_time",
            F.when(F.col("flights") == 0, F.lit(None)).otherwise(
                1
                - (
                    (F.col("cancelled_flights") + F.col("delayed_15_flights"))
                    / F.col("flights")
                )
            ),
        )
    )
    route_path = f"{cfg.gold_uri}/agg_route_reliability_daily"
    route.write.mode("overwrite").parquet(route_path)

    # Delay cause shares among delayed flights
    delayed = fact.filter(F.col("is_delayed_15") == 1)
    cause = delayed.groupBy("fl_date", "carrier_code").agg(
        F.count("*").alias("delayed_flights"),
        F.avg("carrier_delay").alias("avg_carrier_delay"),
        F.avg("weather_delay").alias("avg_weather_delay"),
        F.avg("nas_delay").alias("avg_nas_delay"),
        F.avg("late_aircraft_delay").alias("avg_late_aircraft_delay"),
        F.sum("carrier_delay").alias("sum_carrier_delay"),
        F.sum("weather_delay").alias("sum_weather_delay"),
        F.sum("nas_delay").alias("sum_nas_delay"),
        F.sum("late_aircraft_delay").alias("sum_late_aircraft_delay"),
    )
    cause_path = f"{cfg.gold_uri}/agg_delay_cause_daily"
    cause.write.mode("overwrite").parquet(cause_path)

    if "weather_severity" in fact.columns:
        wx = (
            fact.groupBy("fl_date", "origin_airport", "weather_severity")
            .agg(
                F.count("*").alias("flights"),
                F.avg("arr_delay_minutes").alias("avg_arr_delay"),
                F.sum("is_delayed_15").alias("delayed_15_flights"),
            )
            .filter(F.col("weather_severity").isNotNull())
        )
        wx_path = f"{cfg.gold_uri}/agg_weather_delay_daily"
        wx.write.mode("overwrite").parquet(wx_path)
    else:
        wx = None

    # Dimension snapshots for BI
    dims_written = []
    sample = f"{cfg.local_data_root.rstrip('/')}/sample"
    for name, rel in [
        ("dim_airport", "dim_airport.csv"),
        ("dim_carrier", "dim_carrier_scd2.csv"),
    ]:
        try:
            d = spark.read.option("header", True).option("inferSchema", True).csv(
                f"{sample}/{rel}"
            )
            d.write.mode("overwrite").parquet(f"{cfg.gold_uri}/{name}")
            dims_written.append((name, d))
        except Exception as exc:  # noqa: BLE001
            print(f"WARN: skip dim {name}: {exc}")

    if write_postgres:
        write_jdbc(fact, cfg, "gold.fact_flight_operations")
        write_jdbc(route, cfg, "gold.agg_route_reliability_daily")
        write_jdbc(cause, cfg, "gold.agg_delay_cause_daily")
        if wx is not None:
            write_jdbc(wx, cfg, "gold.agg_weather_delay_daily")
        for name, d in dims_written:
            table = "gold.dim_airport" if name == "dim_airport" else "gold.dim_carrier"
            write_jdbc(d, cfg, table)
        print("Gold marts published to object storage + Postgres")
    else:
        print(f"Gold marts published under {cfg.gold_uri}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--year", type=int, default=None)
    parser.add_argument("--month", type=int, default=None)
    args = parser.parse_args()
    run(year=args.year, month=args.month)


if __name__ == "__main__":
    main()
