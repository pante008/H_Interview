FROM python:3.11-slim-bookworm

USER root

RUN apt-get update && apt-get install -y --no-install-recommends \
      openjdk-17-jre-headless curl bash procps ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /opt/java-home

ENV JAVA_HOME=/opt/java-home \
    SPARK_VERSION=3.5.1 \
    SPARK_HOME=/opt/spark \
    PYSPARK_PYTHON=python3 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/opt/skyflow/src \
    PATH=/opt/spark/bin:/opt/java-home/bin:${PATH}

RUN curl -fsSL "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz" \
      | tar -xz -C /opt \
    && mv /opt/spark-${SPARK_VERSION}-bin-hadoop3 /opt/spark \
    && mkdir -p /opt/spark/work-dir /opt/skyflow

RUN pip install --no-cache-dir \
      pyspark==3.5.1 \
      psycopg2-binary==2.9.9 \
      python-dotenv==1.0.1 \
      pandas==2.2.2

WORKDIR /opt/spark/work-dir
