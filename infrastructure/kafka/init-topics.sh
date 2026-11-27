#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka:29092}"

echo "Waiting for Kafka broker at ${BOOTSTRAP}..."
until /opt/kafka/bin/kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --list >/dev/null 2>&1; do
  sleep 2
done

create_topic() {
  local topic="$1"
  local partitions="$2"
  local retention_ms="$3"
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" \
    --create --if-not-exists \
    --topic "${topic}" \
    --partitions "${partitions}" \
    --replication-factor 1 \
    --config "retention.ms=${retention_ms}"
}

# 5 partitions match the 5 baseline simulated substations for key-based ordering
create_topic "grid.telemetry.raw" 5 604800000
create_topic "grid.telemetry.validated" 5 604800000
create_topic "grid.telemetry.processed" 5 604800000
create_topic "grid.alerts" 3 1209600000
create_topic "grid.telemetry.dlq" 3 2592000000

echo "Kafka topics initialized:"
/opt/kafka/bin/kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --list
