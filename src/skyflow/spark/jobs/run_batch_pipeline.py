"""Single entrypoint to run bronze -> silver -> DQ -> gold for Airflow / local."""

from __future__ import annotations

import argparse
import os
import uuid

from skyflow.common.settings import settings
from skyflow.quality.checks import (
    assert_all_passed,
    check_quarantine_volume,
    check_silver_flights,
    persist_results,
)
from skyflow.spark.jobs import bronze_bts_ingest, gold_marts, silver_flights
from skyflow.spark.utils.spark_session import build_spark


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--input",
        default=os.getenv(
            "BTS_INPUT_PATH",
            "/opt/skyflow/data/sample/bts_flights_sample.csv",
        ),
    )
    parser.add_argument("--year", type=int, default=None)
    parser.add_argument("--month", type=int, default=None)
    parser.add_argument("--skip-dq", action="store_true")
    args = parser.parse_args()

    year = args.year if args.year is not None else (
        int(os.environ["PIPELINE_YEAR"]) if os.getenv("PIPELINE_YEAR") else None
    )
    month = args.month if args.month is not None else (
        int(os.environ["PIPELINE_MONTH"]) if os.getenv("PIPELINE_MONTH") else None
    )

    bronze_bts_ingest.run(args.input, year=year, month=month)
    silver_flights.run(year=year, month=month)

    if not args.skip_dq:
        spark = build_spark("skyflow-dq-batch", settings)
        silver = spark.read.parquet(f"{settings.silver_uri}/flights")
        if year is not None:
            silver = silver.filter(silver.year == year)
        if month is not None:
            silver = silver.filter(silver.month == month)
        results = check_silver_flights(silver) + check_quarantine_volume(spark, settings)
        run_id = f"batch-{uuid.uuid4().hex[:10]}"
        try:
            persist_results(run_id, results, settings)
        except Exception as exc:  # noqa: BLE001
            print(f"WARN: could not persist DQ results: {exc}")
        assert_all_passed(results)

    gold_marts.run(year=year, month=month)
    print("Batch pipeline OK: bronze -> silver -> DQ -> gold")


if __name__ == "__main__":
    main()
