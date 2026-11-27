"""Prometheus metrics registry and FastAPI metrics exposition."""

from fastapi import Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

telemetry_events_received_total = Counter(
    "telemetry_events_received_total",
    "Total number of telemetry events received by a service",
    ["service", "topic"],
)

telemetry_events_processed_total = Counter(
    "telemetry_events_processed_total",
    "Total number of telemetry events successfully processed",
    ["service", "severity"],
)

telemetry_events_failed_total = Counter(
    "telemetry_events_failed_total",
    "Total number of telemetry events that failed processing",
    ["service", "reason"],
)

dlq_events_total = Counter(
    "dlq_events_total",
    "Total number of events routed to the dead-letter queue",
    ["service", "reason"],
)

telemetry_processing_duration_seconds = Histogram(
    "telemetry_processing_duration_seconds",
    "Time spent processing a single telemetry event",
    ["service"],
    buckets=(0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)

kafka_consumer_lag = Gauge(
    "kafka_consumer_lag",
    "Estimated Kafka consumer lag per topic and partition",
    ["service", "topic", "partition"],
)

active_alerts_total = Gauge(
    "active_alerts_total",
    "Current number of active (OPEN or ACKNOWLEDGED) alerts by severity",
    ["severity"],
)

alerts_created_total = Counter(
    "alerts_created_total",
    "Total alerts created",
    ["severity", "category"],
)

alerts_deduplicated_total = Counter(
    "alerts_deduplicated_total",
    "Total duplicate alert events skipped via idempotency",
    ["category"],
)

api_requests_total = Counter(
    "api_requests_total",
    "Total HTTP API requests handled",
    ["service", "method", "path", "status_code"],
)

api_request_duration_seconds = Histogram(
    "api_request_duration_seconds",
    "HTTP API request latency in seconds",
    ["service", "method", "path"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5),
)

database_connection_status = Gauge(
    "database_connection_status",
    "Database connection health (1 = up, 0 = down)",
    ["service"],
)

kafka_connection_status = Gauge(
    "kafka_connection_status",
    "Kafka connection health (1 = up, 0 = down)",
    ["service"],
)

redis_connection_status = Gauge(
    "redis_connection_status",
    "Redis connection health (1 = up, 0 = down)",
    ["service"],
)

outbox_events_published_total = Counter(
    "outbox_events_published_total",
    "Total transactional outbox events published to Kafka",
    ["topic"],
)

outbox_events_failed_total = Counter(
    "outbox_events_failed_total",
    "Total transactional outbox events that failed or dead-lettered",
    ["topic", "reason"],
)

outbox_pending_gauge = Gauge(
    "outbox_pending_events",
    "Current number of pending or in-flight outbox events",
)


def metrics_response() -> Response:
    """Return Prometheus text format metrics response."""
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)
