# Data dictionary

## Kafka topics

| Topic | Key | Value | Notes |
|-------|-----|-------|-------|
| `flight.events` | `flight_id` | Flight lifecycle JSON | 6 partitions |
| `flight.events.dlq` | `flight_id` or poison id | Error envelope JSON | Invalid payloads |

## Bronze

| Path | Description |
|------|-------------|
| `bronze/bts/flights` | Typed BTS land, partition `year`/`month` |
| `bronze/kafka/flight_events` | Raw valid events, partition `event_date`/`event_hour` |
| `bronze/quarantine/*` | Rejected / late rows with reason metadata |

## Silver

| Path | Description |
|------|-------------|
| `silver/flights` | Conformed BTS flights + dim/weather attrs |
| `silver/flight_events_latest` | Latest streaming state per `flight_id` |

## Gold (Postgres schema `gold`)

See `infra/docker/postgres/init.sql` for full DDL. Primary analytical grain is `fact_flight_operations` (`flight_sk`).

## Quality

`quality.pipeline_checks` stores gate results per Airflow/batch `run_id`.
