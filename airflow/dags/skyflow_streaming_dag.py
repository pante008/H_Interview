"""Streaming ops DAG: Kafka health + ensure Spark streaming job is running.

Locally the long-running job is the `spark-streaming` Compose service.
This DAG verifies topics and optionally kicks a one-shot health probe.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "skyflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def check_topics() -> list[str]:
    import os

    from confluent_kafka.admin import AdminClient

    admin = AdminClient({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"]})
    topics = sorted(admin.list_topics(timeout=10).topics)
    required = {
        os.environ.get("KAFKA_TOPIC_FLIGHT_EVENTS", "flight.events"),
        os.environ.get("KAFKA_TOPIC_DLQ", "flight.events.dlq"),
    }
    missing = required - set(topics)
    if missing:
        raise RuntimeError(f"Missing Kafka topics: {sorted(missing)}; have={topics}")
    print(f"Kafka topics OK: {topics}")
    return topics


def check_checkpoint_dir() -> None:
    import os
    from pathlib import Path

    root = Path(os.environ.get("SPARK_CHECKPOINT_PATH", "/opt/skyflow/checkpoints/flight_events"))
    root.mkdir(parents=True, exist_ok=True)
    print(f"Checkpoint root ready: {root}")


with DAG(
    dag_id="skyflow_streaming_ops",
    description="SkyFlow streaming prerequisites + health checks",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule="*/30 * * * *",
    catchup=False,
    tags=["skyflow", "streaming", "kafka"],
) as dag:
    topics = PythonOperator(task_id="check_kafka_topics", python_callable=check_topics)
    checkpoints = PythonOperator(
        task_id="ensure_checkpoint_dir",
        python_callable=check_checkpoint_dir,
    )
    stream_hint = BashOperator(
        task_id="stream_runbook",
        bash_command=(
            "echo 'Local: docker compose --profile streaming up -d spark-streaming' && "
            "echo 'Or: make spark-stream' && "
            "echo 'Producer: make produce'"
        ),
    )
    topics >> checkpoints >> stream_hint
