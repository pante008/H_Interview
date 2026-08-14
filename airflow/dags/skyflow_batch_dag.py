"""Daily / backfillable batch DAG: BTS land -> silver -> DQ -> gold.

Composer-compatible: tasks are plain Python callables (swap to Dataproc on GCP).

Backfill example:
  airflow dags backfill skyflow_batch_bts_pipeline \\
    --start-date 2024-01-01 --end-date 2024-01-31
  (set Airflow Variable bts_input_path to the month CSV, or use params)
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "skyflow",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
    "email_on_failure": False,
}


def _resolve_input(params: dict) -> str:
    from airflow.models import Variable

    if params.get("input_path"):
        return params["input_path"]
    try:
        return Variable.get("bts_input_path")
    except Exception:
        return "/opt/skyflow/data/sample/bts_flights_sample.csv"


def bronze_task(**context) -> str:
    from skyflow.spark.jobs.bronze_bts_ingest import run

    params = context.get("params") or {}
    data_interval_start = context.get("data_interval_start")
    year = params.get("year") or None
    month = params.get("month") or None
    if year == 0:
        year = None
    if month == 0:
        month = None
    if year is None and data_interval_start and params.get("use_interval_partition"):
        year = data_interval_start.year
        month = data_interval_start.month
    return run(_resolve_input(params), year=year, month=month)


def silver_task(**context) -> str:
    from skyflow.spark.jobs.silver_flights import run

    params = context.get("params") or {}
    year = params.get("year") or None
    month = params.get("month") or None
    if year == 0:
        year = None
    if month == 0:
        month = None
    return run(year=year, month=month)


def quality_task(**context) -> None:
    from skyflow.common.settings import settings
    from skyflow.quality.checks import (
        assert_all_passed,
        check_quarantine_volume,
        check_silver_flights,
        persist_results,
    )
    from skyflow.spark.utils.spark_session import build_spark

    spark = build_spark("skyflow-dq-silver", settings)
    df = spark.read.parquet(f"{settings.silver_uri}/flights")
    results = check_silver_flights(df) + check_quarantine_volume(spark, settings)
    run_id = context["run_id"]
    try:
        persist_results(run_id, results, settings)
    except Exception as exc:  # noqa: BLE001
        print(f"WARN: could not persist DQ results: {exc}")
    assert_all_passed(results)


def gold_task(**context) -> None:
    from skyflow.spark.jobs.gold_marts import run

    params = context.get("params") or {}
    year = params.get("year") or None
    month = params.get("month") or None
    if year == 0:
        year = None
    if month == 0:
        month = None
    run(year=year, month=month)


with DAG(
    dag_id="skyflow_batch_bts_pipeline",
    description="SkyFlow medallion batch: bronze -> silver -> DQ -> gold",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["skyflow", "batch", "bts"],
    params={
        "input_path": Param(
            "/opt/skyflow/data/sample/bts_flights_sample.csv",
            type="string",
            description="BTS CSV path (normalized lowercase or official UPPERCASE)",
        ),
        "year": Param(0, type="integer", description="Optional partition year; 0 = all"),
        "month": Param(0, type="integer", description="Optional partition month; 0 = all"),
    },
) as dag:
    land_bronze = PythonOperator(
        task_id="bronze_bts_ingest",
        python_callable=bronze_task,
    )
    build_silver = PythonOperator(
        task_id="silver_flights",
        python_callable=silver_task,
    )
    quality_gate = PythonOperator(
        task_id="silver_quality_gate",
        python_callable=quality_task,
    )
    publish_gold = PythonOperator(
        task_id="gold_marts",
        python_callable=gold_task,
    )

    land_bronze >> build_silver >> quality_gate >> publish_gold


# Explicit backfill-oriented DAG (catchup on) for month partitions
with DAG(
    dag_id="skyflow_batch_bts_backfill",
    description="SkyFlow month backfill with catchup enabled",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    end_date=datetime(2024, 1, 3),
    schedule="@monthly",
    catchup=True,
    max_active_runs=1,
    tags=["skyflow", "batch", "backfill"],
    params={
        "input_path": Param(
            "/opt/skyflow/data/sample/bts_flights_sample.csv",
            type="string",
        ),
    },
) as backfill_dag:

    def bronze_backfill(**context) -> str:
        from skyflow.spark.jobs.bronze_bts_ingest import run

        start = context["data_interval_start"]
        params = context.get("params") or {}
        return run(
            _resolve_input(params),
            year=start.year,
            month=start.month,
        )

    def silver_backfill(**context) -> str:
        from skyflow.spark.jobs.silver_flights import run

        start = context["data_interval_start"]
        return run(year=start.year, month=start.month)

    def gold_backfill(**context) -> None:
        from skyflow.spark.jobs.gold_marts import run

        start = context["data_interval_start"]
        run(year=start.year, month=start.month)

    b = PythonOperator(task_id="bronze", python_callable=bronze_backfill)
    s = PythonOperator(task_id="silver", python_callable=silver_backfill)
    q = PythonOperator(task_id="quality", python_callable=quality_task)
    g = PythonOperator(task_id="gold", python_callable=gold_backfill)
    b >> s >> q >> g
