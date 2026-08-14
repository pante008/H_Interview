"""Data quality gates before publishing gold."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

from pyspark.sql import DataFrame, functions as F

from skyflow.common.settings import Settings, settings as default_settings

try:
    import psycopg2
except ImportError:  # pragma: no cover - optional inside minimal Spark images
    psycopg2 = None  # type: ignore


@dataclass
class CheckResult:
    layer: str
    check_name: str
    status: str
    metric_value: float
    threshold: float
    details: str


def _connect(cfg: Settings):
    if psycopg2 is None:
        raise RuntimeError("psycopg2 not installed; skip persist or use Spark JDBC")
    return psycopg2.connect(
        host=cfg.postgres_host,
        port=cfg.postgres_port,
        dbname=cfg.postgres_db,
        user=cfg.postgres_user,
        password=cfg.postgres_password,
    )


def persist_results(run_id: str, results: list[CheckResult], cfg: Settings | None = None) -> None:
    cfg = cfg or default_settings
    if psycopg2 is None:
        print("WARN: psycopg2 unavailable; DQ results not persisted")
        return
    with _connect(cfg) as conn, conn.cursor() as cur:
        for r in results:
            cur.execute(
                """
                INSERT INTO quality.pipeline_checks
                    (run_id, layer, check_name, status, metric_value, threshold, details, checked_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    run_id,
                    r.layer,
                    r.check_name,
                    r.status,
                    r.metric_value,
                    r.threshold,
                    r.details,
                    datetime.now(timezone.utc),
                ),
            )
        conn.commit()


def check_silver_flights(df: DataFrame) -> list[CheckResult]:
    total = df.count()
    null_sk = df.filter(F.col("flight_sk").isNull()).count()
    dupes = df.groupBy("flight_sk").count().filter(F.col("count") > 1).count()
    cancel_rate = (
        df.agg(F.avg("is_cancelled").alias("r")).collect()[0]["r"] if total else 0.0
    )
    null_origin = df.filter(F.col("origin_airport").isNull()).count() if total else 0
    extreme_delay = (
        df.filter(F.abs("arr_delay_minutes") > 1440).count() if total else 0
    )

    results = [
        CheckResult(
            "silver",
            "row_count_gt_0",
            "PASS" if total > 0 else "FAIL",
            float(total),
            1.0,
            f"rows={total}",
        ),
        CheckResult(
            "silver",
            "flight_sk_not_null",
            "PASS" if null_sk == 0 else "FAIL",
            float(null_sk),
            0.0,
            f"null_flight_sk={null_sk}",
        ),
        CheckResult(
            "silver",
            "flight_sk_unique",
            "PASS" if dupes == 0 else "FAIL",
            float(dupes),
            0.0,
            f"duplicate_keys={dupes}",
        ),
        CheckResult(
            "silver",
            "origin_airport_not_null",
            "PASS" if null_origin == 0 else "FAIL",
            float(null_origin),
            0.0,
            f"null_origin={null_origin}",
        ),
        CheckResult(
            "silver",
            "arr_delay_bounded_24h",
            "PASS" if extreme_delay == 0 else "FAIL",
            float(extreme_delay),
            0.0,
            f"extreme_delay_rows={extreme_delay}",
        ),
        CheckResult(
            "silver",
            "cancel_rate_sane",
            "PASS" if cancel_rate is not None and cancel_rate < 0.25 else "WARN",
            float(cancel_rate or 0.0),
            0.25,
            f"cancel_rate={cancel_rate}",
        ),
    ]
    return results


def check_quarantine_volume(spark, cfg: Settings, max_rows: int = 500) -> list[CheckResult]:
    """Fail if quarantine spill for today looks pathological."""
    results: list[CheckResult] = []
    for name in ("bts_ingest", "silver_flights", "kafka_invalid", "kafka_late"):
        path = f"{cfg.bronze_uri}/quarantine/{name}"
        try:
            q = spark.read.parquet(path)
            n = q.count()
        except Exception:
            n = 0
        results.append(
            CheckResult(
                "quarantine",
                f"{name}_volume",
                "PASS" if n <= max_rows else "WARN",
                float(n),
                float(max_rows),
                f"quarantine_rows={n} path={path}",
            )
        )
    return results


def assert_all_passed(results: list[CheckResult], fail_on_warn: bool = False) -> None:
    failures = [r for r in results if r.status == "FAIL"]
    if fail_on_warn:
        failures.extend(r for r in results if r.status == "WARN")
    if failures:
        msg = "; ".join(f"{r.check_name}:{r.details}" for r in failures)
        raise AssertionError(f"Quality gate failed: {msg}")
