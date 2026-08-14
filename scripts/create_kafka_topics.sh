#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-localhost:19092}"
TOPIC_EVENTS="${KAFKA_TOPIC_FLIGHT_EVENTS:-flight.events}"
TOPIC_DLQ="${KAFKA_TOPIC_DLQ:-flight.events.dlq}"

echo "Creating Kafka topics on ${BOOTSTRAP}"

docker compose exec -T redpanda rpk topic create "${TOPIC_EVENTS}" -p 6 -r 1 || true
docker compose exec -T redpanda rpk topic create "${TOPIC_DLQ}" -p 3 -r 1 || true

docker compose exec -T redpanda rpk topic list
