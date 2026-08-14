"""Shared Spark write helpers (partition overwrite, quarantine, JDBC)."""

from __future__ import annotations

from datetime import datetime, timezone

from pyspark.sql import DataFrame, functions as F

from skyflow.common.settings import Settings


def with_quarantine_meta(df: DataFrame, reason: str, source: str) -> DataFrame:
    return (
        df.withColumn("quarantine_reason", F.lit(reason))
        .withColumn("quarantine_source", F.lit(source))
        .withColumn(
            "quarantined_at",
            F.lit(datetime.now(timezone.utc)).cast("timestamp"),
        )
    )


def write_quarantine(df: DataFrame, cfg: Settings, name: str) -> None:
    if df.rdd.isEmpty():
        return
    path = f"{cfg.bronze_uri}/quarantine/{name}"
    (
        df.withColumn("q_date", F.to_date("quarantined_at"))
        .write.mode("append")
        .partitionBy("q_date")
        .parquet(path)
    )
    print(f"Quarantine append -> {path} rows={df.count()}")


def write_partitioned_overwrite(
    df: DataFrame,
    path: str,
    partition_cols: list[str],
) -> None:
    """Dynamic partition overwrite: only replace partitions present in df."""
    (
        df.write.mode("overwrite")
        .option("partitionOverwriteMode", "dynamic")
        .partitionBy(*partition_cols)
        .parquet(path)
    )


def jdbc_props(cfg: Settings) -> dict[str, str]:
    return {
        "user": cfg.postgres_user,
        "password": cfg.postgres_password,
        "driver": "org.postgresql.Driver",
        "stringtype": "unspecified",
    }


def write_jdbc(
    df: DataFrame,
    cfg: Settings,
    table: str,
    mode: str = "overwrite",
) -> None:
    (
        df.write.mode(mode)
        .format("jdbc")
        .option("url", cfg.postgres_jdbc_url)
        .option("dbtable", table)
        .options(**jdbc_props(cfg))
        .save()
    )


def filter_year_month(
    df: DataFrame,
    year: int | None,
    month: int | None,
) -> DataFrame:
    out = df
    if year is not None:
        out = out.filter(F.col("year") == year)
    if month is not None:
        out = out.filter(F.col("month") == month)
    return out
