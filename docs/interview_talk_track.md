# Interview talk track (10–15 min)

## Opening (30s)

> SkyFlow is a flight-operations lakehouse. Airlines lose money and trust from delays. I built batch + streaming pipelines so ops can answer: which routes are chronically late, why (cause codes + weather), and whether delay bursts are spiking right now.

## Architecture walk (3 min)

Draw: BTS CSV → bronze → silver (dims/weather/SCD2) → DQ → gold Postgres; simulator → Kafka → Spark Structured Streaming → bronze/silver/metrics/DLQ; Airflow orchestrates.

Emphasize **why each tool**: Kafka for ordered flight lifecycle, Spark for heavy reshape + watermarks, Airflow for retries/backfills/gates.

## Deep dives (pick 2–3)

1. **Idempotency** — dynamic partition overwrite on `year`/`month`; streaming checkpoints; Kafka key = `flight_id`.
2. **Late data** — 15-minute watermark on burst metrics; late events still land in bronze with `is_late`, plus quarantine path for demo/audit.
3. **DLQ** — invalid JSON / null keys / bad event_type → Kafka DLQ + quarantine parquet.
4. **SCD2** — `dim_carrier` valid_from/to; Alaska Airlines alliance change joined as-of `fl_date`.
5. **DQ** — null/unique `flight_sk`, delay bounds, cancel-rate WARN, quarantine volume; gate before gold.
6. **Backfills** — `skyflow_batch_bts_backfill` catchup DAG + `--year/--month` CLI.

## Demo script (3 min)

1. Airflow graph: `skyflow_batch_bts_pipeline` success
2. Streamlit: on-time table + delay-cause chart
3. Redpanda: `flight.events` + `flight.events.dlq`
4. MinIO/local lake paths or `data/bronze|silver|gold`
5. Show a quarantine partition or DQ rows in Streamlit

## Resume bullets

- Built **SkyFlow**, an end-to-end flight-ops lakehouse (Kafka + PySpark batch/streaming + Airflow) for delay root-cause and route reliability.
- Implemented medallion pipelines with **idempotent partition loads**, **watermarked late-event handling**, **DLQ/quarantine**, and **DQ gates** before gold publish.
- Modeled star-schema marts (route reliability, delay causes, weather correlation, live delay bursts) and demoed them in Streamlit + Airflow.

## Honest scope

Local Docker first; GCP (GCS/Dataproc/Composer/BQ) is a promotion path documented under `infra/gcp/`. Weather is synthetic but join logic matches a real NOAA/Open-Meteo feed.
