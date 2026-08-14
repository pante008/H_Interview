"""SparkSession factory with MinIO/S3A defaults for local lakehouse."""

from __future__ import annotations

from pyspark.sql import SparkSession

from skyflow.common.settings import Settings, settings as default_settings


def build_spark(
    app_name: str,
    cfg: Settings | None = None,
    extra_packages: list[str] | None = None,
) -> SparkSession:
    cfg = cfg or default_settings

    packages = list(extra_packages or [])
    if not packages:
        packages.append("org.postgresql:postgresql:42.7.3")
        if cfg.storage_backend == "s3":
            packages.extend(
                [
                    "org.apache.hadoop:hadoop-aws:3.3.4",
                    "com.amazonaws:aws-java-sdk-bundle:1.12.262",
                ]
            )
        if cfg.storage_backend == "gcs":
            packages.append("com.google.cloud.spark:spark-3.5-bigquery:0.41.0")

    builder = (
        SparkSession.builder.appName(app_name)
        .master(cfg.spark_master)
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    )
    if packages:
        builder = builder.config("spark.jars.packages", ",".join(packages))

    if cfg.storage_backend == "s3":
        endpoint = cfg.s3_endpoint
        builder = (
            builder.config("spark.hadoop.fs.s3a.endpoint", endpoint)
            .config("spark.hadoop.fs.s3a.access.key", cfg.s3_access_key)
            .config("spark.hadoop.fs.s3a.secret.key", cfg.s3_secret_key)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            .config(
                "spark.hadoop.fs.s3a.connection.ssl.enabled",
                str(cfg.use_ssl).lower(),
            )
            .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                    "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        )

    return builder.getOrCreate()
