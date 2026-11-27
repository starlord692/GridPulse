# GridPulse Monitoring & Troubleshooting Guide

## 1. Observability Stack

- **Structured JSON Logging**: Every service configures `JsonLogFormatter` (`backend/shared/gridpulse_shared/logging.py`), attaching `timestamp`, `level`, `service`, `correlation_id`, and `event_id` via `contextvars`.
- **Prometheus Metrics** (`backend/shared/gridpulse_shared/metrics.py`):
  - `telemetry_events_received_total{service, topic}`
  - `telemetry_events_processed_total{service, severity}`
  - `telemetry_events_failed_total{service, reason}`
  - `dlq_events_total{service, reason}`
  - `telemetry_processing_duration_seconds{service}`
  - `kafka_consumer_lag{service, topic, partition}`
  - `active_alerts_total{severity}`
  - `alerts_created_total{severity, category}` / `alerts_deduplicated_total{category}`
  - `api_requests_total` & `api_request_duration_seconds`
  - `database_connection_status`, `kafka_connection_status`, `redis_connection_status`
- **Grafana Dashboards** (`infrastructure/grafana/dashboards/`):
  1. `01-grid-telemetry-overview.json`
  2. `02-kafka-streaming-health.json`
  3. `03-backend-service-health.json`
  4. `04-api-performance.json`
  5. `05-alert-monitoring.json`

---

## 2. How to Investigate a Failed Event

1. **Check DLQ & Failure Metrics**:
   Query Prometheus for `increase(dlq_events_total[15m])` or `increase(telemetry_events_failed_total[15m])` grouped by `service` and `reason` (`malformed_json`, `schema_validation`, `db_retry_exhausted`).
2. **Inspect Dead-Letter Queue (`grid.telemetry.dlq`)**:
   ```bash
   docker exec -it gridpulse-kafka /opt/kafka/bin/kafka-console-consumer.sh \
     --bootstrap-server localhost:29092 \
     --topic grid.telemetry.dlq \
     --from-beginning --max-messages 10
   ```
   Every DLQ message is a `DLQEnvelope` containing `dlq_id`, `source_service`, `source_topic`, `partition`, `offset`, `error_type`, `error_message`, `retry_count`, and `original_payload`.
3. **Correlate Across Logs**:
   Extract `correlation_id` or `event_id` from the DLQ payload (or API `X-Correlation-ID` response header) and filter service logs:
   ```bash
   docker compose logs telemetry-ingestion telemetry-processor alert-service | grep "<event_id>"
   ```

---

## 3. Common Troubleshooting Scenarios

- **Service `/ready` returns `503 Service Unavailable`**:
  Check the JSON `dependencies` array in the `/ready` response (`postgresql`, `kafka`, `redis`) to see which dependency failed healthcheck and its error message.
- **Kafka consumer lag growing (`kafka_consumer_lag > 0`)**:
  Verify `telemetry-processor` database latency (`database_connection_status` & `telemetry_processing_duration_seconds`), or scale replicas of `telemetry-ingestion` / `telemetry-processor` up to the topic partition count (`5`).
- **WebSocket shows disconnected in UI**:
  Verify JWT token has not expired and Redis is reachable (`redis_connection_status == 1`) so `api-gateway` Pub/Sub fan-out can relay events.
