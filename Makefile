.PHONY: help bootstrap up down produce sample topics refdata spark-batch spark-stream dashboard test migrate-db

help:
	@echo "SkyFlow targets:"
	@echo "  make up            - start core infra (postgres, kafka, minio, spark, airflow)"
	@echo "  make bootstrap     - topics + sample BTS + dims/weather"
	@echo "  make produce       - Kafka flight-event producer"
	@echo "  make spark-batch   - bronze->silver->DQ->gold on sample"
	@echo "  make spark-stream  - Structured Streaming job (profile)"
	@echo "  make dashboard     - Streamlit ops UI (profile)"
	@echo "  make test          - unit tests"
	@echo "  make migrate-db    - apply additive SQL if volume already exists"

up:
	mkdir -p airflow/logs checkpoints data/raw data/bronze data/silver data/gold
	cp -n .env.example .env || true
	docker compose build spark-master airflow-init
	docker compose up -d postgres redpanda redpanda-console minio minio-init spark-master spark-worker airflow-init airflow-webserver airflow-scheduler

down:
	docker compose down

bootstrap: sample refdata topics
	@echo "Bootstrap complete."
	@echo "  Airflow   http://localhost:8080 (admin/admin)"
	@echo "  MinIO     http://localhost:9001 (minio/minio12345)"
	@echo "  Redpanda  http://localhost:8081"
	@echo "  Dashboard make dashboard -> http://localhost:8501"

sample:
	python3 scripts/generate_sample_bts.py

refdata:
	python3 scripts/generate_reference_data.py

topics:
	bash scripts/create_kafka_topics.sh

produce:
	docker compose --profile producer up -d --build flight-producer

spark-batch:
	docker compose exec -e PYTHONPATH=/opt/skyflow/src -e WRITE_POSTGRES=true \
	  -e POSTGRES_HOST=postgres -e STORAGE_BACKEND=local -e LOCAL_DATA_ROOT=/opt/skyflow/data \
	  -e SPARK_MASTER=local[*] -e PYSPARK_PYTHON=python3 \
	  spark-master bash -lc '\
	    /opt/spark/bin/spark-submit --master local[*] \
	      --packages org.postgresql:postgresql:42.7.3 \
	      /opt/skyflow/src/skyflow/spark/jobs/run_batch_pipeline.py \
	      --input /opt/skyflow/data/sample/bts_flights_sample.csv'

spark-stream:
	docker compose --profile streaming up -d spark-streaming

dashboard:
	docker compose --profile dashboard up -d --build dashboard

migrate-db:
	docker compose exec -T postgres psql -U skyflow -d skyflow < infra/docker/postgres/migrate.sql

test:
	PYSPARK_PYTHON=$(CURDIR)/.venv/bin/python PYTHONPATH=src .venv/bin/pytest -q
