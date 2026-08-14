# SkyFlow — Flight Operations Intelligence Platform

End-to-end **data engineering lakehouse** for US flight delay, cancellation, and route-reliability analytics.

Airlines lose money and passenger trust when delays cascade. Ops teams need answers they can defend:

1. Which routes and carriers are chronically late?
2. Is the delay carrier, weather, NAS, or late aircraft?
3. Are delay/cancellation **bursts** spiking in the last few minutes?
4. How trustworthy is the data (freshness, duplicates, quarantined events)?

SkyFlow answers those questions from **historical BTS On-Time Performance** plus **near-real-time Kafka flight events**, orchestrated by Airflow, transformed in PySpark (batch + Structured Streaming), and served as gold marts in Postgres + Streamlit.

**Stack:** Kafka (Redpanda) · PySpark 3.5.1 · Airflow 2.9 · MinIO · Postgres · Streamlit · Docker Compose · GCP promotion path

---

## Why this project exists

Most “ETL demo” repos stop at a CSV → database load. Interviewers care whether you can **design a pipeline that fails safely**:

| Real ops problem | How SkyFlow handles it |
|------------------|------------------------|
| History vs live ops | Batch BTS months + Kafka lifecycle events (`SCHEDULED` → `DEPARTED` → `LANDED` / `DELAYED` / `CANCELLED`) |
| Dirty / late data | Quarantine tables, Kafka DLQ, 15-minute watermarks |
| Re-runs and backfills | Dynamic partition overwrite by `year`/`month`; monthly catchup DAG |
| Untrustworthy gold | DQ gates (null SK, uniqueness, delay bounds) **before** gold publish |
| “Why was it late?” | Delay-cause mix + weather severity joined into facts |
| Show, don’t tell | Working Airflow DAGs, Spark cluster, Kafka console, ops dashboard |

That is the difference between a toy notebook and a system you can talk about for 20 minutes.

---

## Live demo (local Docker)

<p align="center">
  <img src="docs/images/dashboard_ontime.png" alt="SkyFlow on-time performance dashboard" width="900"/>
</p>

<p align="center"><em>Ops question: which routes and carriers are chronically late?</em></p>

<p align="center">
  <img src="docs/images/dashboard_live_bursts.png" alt="SkyFlow live delay burst dashboard" width="900"/>
</p>

<p align="center"><em>Near-real-time 5-minute delay/cancellation bursts by origin airport.</em></p>

### Orchestration — Airflow

<p align="center">
  <img src="docs/images/airflow_dags.png" alt="Airflow DAGs for SkyFlow" width="900"/>
</p>

Three DAGs, all active:

| DAG | Schedule | Role |
|-----|----------|------|
| `skyflow_batch_bts_pipeline` | `@daily` | Bronze → silver → DQ → gold |
| `skyflow_batch_bts_backfill` | `@monthly` | Catchup / month partition reload |
| `skyflow_streaming_ops` | every 30 min | Kafka topic + checkpoint health |

### Streaming backbone — Redpanda (Kafka API)

<p align="center">
  <img src="docs/images/redpanda_console.png" alt="Redpanda Console cluster overview" width="900"/>
</p>

Topics: `flight.events` (6 partitions, key = `flight_id`) and `flight.events.dlq`.

### Compute — Spark 3.5.1

<p align="center">
  <img src="docs/images/spark_master.png" alt="Apache Spark master UI" width="900"/>
</p>

Local cluster used for PySpark batch ETL and Structured Streaming.

### Storage — medallion lake

<p align="center">
  <img src="docs/images/minio_buckets.png" alt="MinIO bronze silver gold buckets" width="900"/>
</p>

S3-compatible buckets `skyflow-bronze` / `skyflow-silver` / `skyflow-gold` (MinIO). Default laptop path writes the same layers to `data/{bronze,silver,gold}` so the pipeline runs without S3 credentials.

---

## Architecture

```text
BTS monthly CSV ──► bronze/bts/flights ──► Spark silver ──► DQ gate ──► gold marts ──► Postgres + Streamlit
                              ▲
Flight event simulator ──► Kafka (flight.events + DLQ)
                              │
                   Spark Structured Streaming
                              ├─ bronze/kafka/flight_events
                              ├─ silver/flight_events_latest
                              ├─ quarantine (invalid + late)
                              └─ gold/agg_delay_burst_5m  (watermarked 5-min windows)

Airflow schedules ingest, transforms, quality, backfills, and stream health.
```

| Layer | What lives there |
|-------|------------------|
| **Bronze** | Immutable land: typed BTS parquet + raw Kafka events |
| **Silver** | Conformed flights, SCD2 carrier as-of `fl_date`, origin weather, latest event state |
| **Gold** | Star-style marts for OTP, delay causes, weather correlation, live bursts |
| **Quarantine** | Missing keys, out-of-range delays, unparseable Kafka JSON, late events |

Deeper design notes: [docs/architecture.md](docs/architecture.md) · [docs/data_dictionary.md](docs/data_dictionary.md)

---

## Analytical model (gold)

| Table | Grain | Answers |
|-------|-------|---------|
| `fact_flight_operations` | one flight departure | delay minutes, cancel/divert flags, cause minutes, weather |
| `agg_route_reliability_daily` | route × carrier × day | on-time %, delayed/cancelled counts |
| `agg_delay_cause_daily` | carrier × day | carrier / weather / NAS / late-aircraft mix |
| `agg_weather_delay_daily` | airport × severity × day | delay vs FAIR / ADVERSE / SEVERE |
| `agg_delay_burst_5m` | 5-min window × origin | live delay/cancel spikes |
| `flight_events_latest` | `flight_id` | current streaming state |
| `dim_airport` / `dim_carrier` | reference (carrier is **SCD Type 2**) | as-of joins |

---

## Engineering depth (what reviewers should look for)

**Ingestion & messaging**
- Kafka keys = `flight_id` for ordered partition locality
- Producer injects ~2% poison payloads and ~5% late events on purpose
- Invalid JSON / null keys / bad `event_type` → `flight.events.dlq` + quarantine parquet

**Spark**
- Batch: dynamic partition overwrite (`year`/`month`) — idempotent re-runs
- Streaming: `foreachBatch`, checkpoints, 15-minute watermark on burst metrics
- Late events still land in bronze (`is_late=1`) and a `kafka_late` quarantine path

**Quality**
- Silver gates: row count, non-null unique `flight_sk`, origin present, delay bounded to 24h
- Cancel-rate WARN; quarantine volume tracked
- Gold is **not** published if FAIL checks fire

**Modeling**
- `flight_sk` = `fl_date|carrier|flight_number|origin|dest`
- SCD2 `dim_carrier` (Alaska alliance change as-of `fl_date`)
- Weather joined on origin airport + CRS departure hour

**Orchestration**
- Retries, daily + monthly DAGs, documented backfill CLI
- Composer-compatible Python callables (swap to Dataproc on GCP)

---

## Quick start

```bash
cp .env.example .env
make up && make bootstrap && make migrate-db
make spark-batch
make produce && make spark-stream
make dashboard
```

| Service | URL | Login |
|---------|-----|-------|
| Airflow | http://localhost:8080 | `admin` / `admin` |
| Streamlit | http://localhost:8501 | — |
| MinIO | http://localhost:9001 | `minio` / `minio12345` |
| Redpanda Console | http://localhost:8081 | — |
| Spark master | http://localhost:8082 | — |
| Postgres | `localhost:5432` db `skyflow` | `skyflow` / `skyflow` |

Full runbook and failure drills: [docs/runbook.md](docs/runbook.md)

**Real BTS month** (after downloading the official zip from Transtats):

```bash
python3 scripts/download_bts.py --zip ~/Downloads/On_Time_*.zip --normalize
```

---

## Repo layout

```text
airflow/dags/          Batch, backfill, streaming-ops DAGs
src/skyflow/           Producers, Spark jobs, quality, Streamlit
data/sample/           BTS-shaped sample + airport/carrier/weather dims
infra/                 Docker (Spark, Airflow, Postgres) + GCP notes
scripts/               Sample gen, BTS normalize, Kafka topics
docs/                  Architecture, runbook, talk track, screenshots
tests/                 Unit tests (pytest + local Spark)
```

---

## Design choices

| Choice | Decision | Why |
|--------|----------|-----|
| Airflow | Docker locally; Composer-compatible DAGs | Learn Airflow deeply without Composer cost |
| Object store | Local FS default; MinIO buckets ready | Fast laptop loop; same S3 patterns later |
| Kafka | Redpanda | Kafka API, lighter local footprint |
| Spark | Compose `local[*]` → Dataproc later | Same job entrypoints |
| Warehouse | Postgres gold → BigQuery on GCP | Identical mart grain |

GCP promotion checklist: [infra/gcp/README.md](infra/gcp/README.md)

---

## Resume bullets

- Built **SkyFlow**, an end-to-end flight-ops lakehouse (Kafka + PySpark batch/streaming + Airflow) for delay root-cause and route reliability.
- Implemented medallion pipelines with **idempotent partition loads**, **watermarked late-event handling**, **DLQ/quarantine**, and **DQ gates** before gold publish.
- Modeled star-schema marts (route reliability, delay causes, weather correlation, live delay bursts) and served them in Streamlit + Airflow.

Interview talk track: [docs/interview_talk_track.md](docs/interview_talk_track.md)

---

## Honest scope

Local Docker first. Weather is **synthetic but join-correct** (same grain as a NOAA / Open-Meteo feed). GCP (GCS, Dataproc, Composer, BigQuery) is documented as a promotion path, not a day-1 dependency.

That is intentional: the pipeline is correct and demoable without a cloud bill, and the code is structured so the storage/compute/warehouse endpoints can swap.
