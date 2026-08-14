"""Central configuration for SkyFlow (local Docker + GCP-ready)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

try:
    from dotenv import load_dotenv

    env_path = Path(__file__).resolve().parents[3] / ".env"
    if env_path.exists():
        load_dotenv(env_path)
except ImportError:
    pass


def _env(name: str, default: str | None = None) -> str:
    value = os.getenv(name, default)
    if value is None:
        raise RuntimeError(f"Missing required env var: {name}")
    return value


@dataclass(frozen=True)
class Settings:
    storage_backend: str  # local | s3 | gcs
    local_data_root: str

    kafka_bootstrap: str
    topic_flight_events: str
    topic_dlq: str

    s3_endpoint: str
    s3_access_key: str
    s3_secret_key: str
    s3_region: str
    bucket_bronze: str
    bucket_silver: str
    bucket_gold: str
    use_ssl: bool

    spark_master: str
    spark_checkpoint_path: str

    postgres_host: str
    postgres_port: int
    postgres_db: str
    postgres_user: str
    postgres_password: str

    producer_events_per_sec: float
    producer_seed: int

    gcp_project_id: str | None
    gcs_bucket_bronze: str | None
    bq_dataset: str

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            storage_backend=_env("STORAGE_BACKEND", "local").lower(),
            local_data_root=_env("LOCAL_DATA_ROOT", "/opt/skyflow/data"),
            kafka_bootstrap=_env("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"),
            topic_flight_events=_env("KAFKA_TOPIC_FLIGHT_EVENTS", "flight.events"),
            topic_dlq=_env("KAFKA_TOPIC_DLQ", "flight.events.dlq"),
            s3_endpoint=_env("S3_ENDPOINT", "http://localhost:9000"),
            s3_access_key=_env("S3_ACCESS_KEY", "minio"),
            s3_secret_key=_env("S3_SECRET_KEY", "minio12345"),
            s3_region=_env("S3_REGION", "us-east-1"),
            bucket_bronze=_env("S3_BUCKET_BRONZE", "skyflow-bronze"),
            bucket_silver=_env("S3_BUCKET_SILVER", "skyflow-silver"),
            bucket_gold=_env("S3_BUCKET_GOLD", "skyflow-gold"),
            use_ssl=_env("USE_SSL", "false").lower() == "true",
            spark_master=_env("SPARK_MASTER", "local[*]"),
            spark_checkpoint_path=_env(
                "SPARK_CHECKPOINT_PATH", "/tmp/skyflow/checkpoints/flight_events"
            ),
            postgres_host=_env("POSTGRES_HOST", "localhost"),
            postgres_port=int(_env("POSTGRES_PORT", "5432")),
            postgres_db=_env("POSTGRES_DB", "skyflow"),
            postgres_user=_env("POSTGRES_USER", "skyflow"),
            postgres_password=_env("POSTGRES_PASSWORD", "skyflow"),
            producer_events_per_sec=float(_env("PRODUCER_EVENTS_PER_SEC", "5")),
            producer_seed=int(_env("PRODUCER_SEED", "42")),
            gcp_project_id=os.getenv("GCP_PROJECT_ID") or None,
            gcs_bucket_bronze=os.getenv("GCS_BUCKET_BRONZE") or None,
            bq_dataset=_env("BQ_DATASET", "skyflow_gold"),
        )

    @property
    def postgres_jdbc_url(self) -> str:
        return (
            f"jdbc:postgresql://{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    def _layer_uri(self, layer: str, bucket: str) -> str:
        if self.storage_backend == "local":
            return f"{self.local_data_root.rstrip('/')}/{layer}"
        if self.storage_backend == "gcs":
            return f"gs://{bucket}"
        return f"s3a://{bucket}"

    @property
    def bronze_uri(self) -> str:
        return self._layer_uri("bronze", self.bucket_bronze)

    @property
    def silver_uri(self) -> str:
        return self._layer_uri("silver", self.bucket_silver)

    @property
    def gold_uri(self) -> str:
        return self._layer_uri("gold", self.bucket_gold)


settings = Settings.from_env()
