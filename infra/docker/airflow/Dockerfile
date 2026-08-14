FROM apache/airflow:2.9.3-python3.11

USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*
USER airflow

RUN pip install --no-cache-dir \
    pyspark==3.5.1 \
    confluent-kafka==2.5.3 \
    psycopg2-binary==2.9.9 \
    pandas==2.2.2 \
    python-dotenv==1.0.1

ENV PYTHONPATH=/opt/skyflow/src:/opt/airflow/dags
