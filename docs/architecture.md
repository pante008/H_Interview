# SkyFlow Architecture

## Business problem

US flight operations teams need a trustworthy view of:

1. On-time performance by route/carrier/day
2. Delay root-cause mix (carrier / weather / NAS / late aircraft)
3. Near-real-time delay/cancellation burst detection
4. Weather severity vs arrival delay correlation

## Logical architecture

```text
                    ┌─────────────────┐
   BTS monthly CSV  │  Airflow DAG    │
         │          │  batch/backfill │
         ▼          └────────┬────────┘
   Object storage            │
   bronze/bts/flights ◄──────┘
         │
         ▼
   Spark silver/flights ── DQ gates ── gold marts (Postgres/BQ)
         │                  │
         │                  └── quarantine/* (bad rows / late events)
         │
   Event simulator ── Kafka flight.events ──(+ DLQ flight.events.dlq)
         │
         ▼
   Spark Structured Streaming (foreachBatch)
         ├─ bronze/kafka/flight_events
         ├─ silver/flight_events_latest
         ├─ quarantine (invalid + late)
         └─ gold/agg_delay_burst_5m (watermarked 5-min windows)
```

## Why Kafka + Spark + Airflow together

| Tool | Responsibility |
|------|----------------|
| Kafka | Durable event bus for flight lifecycle; keyed by `flight_id`; DLQ topic |
| Spark batch | Historical reshape / SCD2 + weather joins / marts |
| Spark streaming | Low-latency bronze land, latest state, watermarked bursts, late path |
| Airflow | Schedule, retry, backfill DAG, quality gate ordering, stream health |

## Data model (gold)

| Table | Grain |
|-------|-------|
| `fact_flight_operations` | one row per flight departure |
| `agg_route_reliability_daily` | route × carrier × day |
| `agg_delay_cause_daily` | carrier × day delay-cause averages |
| `agg_weather_delay_daily` | airport × weather severity × day |
| `agg_delay_burst_5m` | streaming 5-min windows |
| `flight_events_latest` | latest Kafka state per `flight_id` |
| `dim_airport` / `dim_carrier` | reference (carrier is SCD2) |

## Idempotency & failure modes

- Batch: dynamic partition overwrite by `year`/`month`
- Streaming: checkpoints under `SPARK_CHECKPOINT_PATH`
- Kafka keys = `flight_id` for ordered partition locality
- Invalid JSON / null keys → `flight.events.dlq` + `bronze/quarantine/kafka_invalid`
- Events older than 15 minutes vs processing time → `bronze/quarantine/kafka_late` (still landed in bronze with `is_late=1`)
- DQ gate blocks gold publish on FAIL checks

## Local vs GCP

| Local | GCP |
|-------|-----|
| MinIO / local FS | GCS |
| Redpanda | Managed Kafka |
| Bitnami Spark / local[*] | Dataproc |
| Docker Airflow | Cloud Composer (same DAG code) |
| Postgres gold | BigQuery |

See `infra/gcp/README.md` and `docs/runbook.md`.
