# SkyFlow runbook

## One-shot local demo

```bash
cp .env.example .env
make up                 # wait ~60–90s for Airflow healthy
make bootstrap          # sample + dims/weather + Kafka topics
make migrate-db         # safe if Postgres volume already existed
make spark-batch        # bronze → silver → DQ → gold
make produce            # Kafka events
make spark-stream       # Structured Streaming
make dashboard          # http://localhost:8501
```

| Service | URL |
|---------|-----|
| Airflow | http://localhost:8080 (admin/admin) |
| Streamlit | http://localhost:8501 |
| MinIO | http://localhost:9001 |
| Redpanda Console | http://localhost:8081 |
| Spark master UI | http://localhost:8082 |

## Backfill a month partition

1. Place normalized CSV at `data/raw/bts/normalized_YYYY_MM.csv`
2. Trigger Airflow DAG `skyflow_batch_bts_backfill` **or**:

```bash
docker compose exec spark-master bash -lc '
  export PYTHONPATH=/opt/skyflow/src WRITE_POSTGRES=true POSTGRES_HOST=postgres
  spark-submit --master local[*] --packages org.postgresql:postgresql:42.7.3 \
    /opt/skyflow/src/skyflow/spark/jobs/run_batch_pipeline.py \
    --input /opt/skyflow/data/raw/bts/normalized_2024_01.csv \
    --year 2024 --month 1'
```

Dynamic partition overwrite replaces only that `year=YYYY/month=MM` slice.

## Real BTS month

```bash
# After downloading the official zip from Transtats:
python scripts/download_bts.py --zip ~/Downloads/On_Time_Reporting_*.zip --normalize
# then point --input at data/raw/bts/normalized_*.csv
```

## Interview failure drills

| Drill | How |
|-------|-----|
| Poison messages | Producer injects ~2% bad payloads → DLQ + quarantine |
| Late events | Producer injects ~5% old `event_ts` → `kafka_late` quarantine |
| Bad BTS rows | Null natural keys → `bts_ingest` quarantine |
| DQ block | Empty silver or null `flight_sk` fails Airflow quality task |
| Restart stream | Kill `spark-streaming`; restart resumes from checkpoint |

## Tear down

```bash
make down
# full reset including warehouse:
docker compose down -v
```
