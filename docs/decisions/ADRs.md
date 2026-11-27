# Architecture Decision Records (ADRs)

## ADR-001: Apache Kafka in KRaft Mode as the Streaming Backbone
- **Context**: Real-time substation telemetry requires decoupled ingestion, replayability, ordered per-substation processing, and independent consumer scaling.
- **Decision**: Use Apache Kafka 3.9.0 in KRaft mode (ZooKeeper-less) with 5 topic streams (`raw`, `validated`, `processed`, `alerts`, `dlq`).
- **Consequences**: Eliminates ZooKeeper operational overhead while providing durable log retention, partition-level parallelism, and consumer group offset tracking.

## ADR-002: Microservice Separation Over a Single FastAPI Monolith
- **Context**: Ingestion validation, stateful DB persistence, alert deduplication, simulation, and client-facing API serving have different scaling profiles and failure modes.
- **Decision**: Split into 5 independent Python services (`simulator`, `telemetry-ingestion`, `telemetry-processor`, `alert-service`, `api-gateway`), sharing only stateless schemas/models/utilities via `backend/shared`.
- **Consequences**: A spike in malformed raw telemetry isolates backpressure to `telemetry-ingestion` without degrading operator WebSocket responsiveness in `api-gateway`.

## ADR-003: PostgreSQL + Alembic for Durable Telemetry & Alert State
- **Context**: Telemetry readings, substation metadata, alert lifecycles, and security audit logs require ACID transactions, relational foreign keys, numeric precision (`Numeric`), and unique constraints.
- **Decision**: Use PostgreSQL 16 with SQLAlchemy 2.x async ORM and Alembic migrations (`0001_initial_schema.py`), reserving Redis strictly for volatile snapshots, rate limits, and WebSocket Pub/Sub.
- **Consequences**: Guarantees durable history and enforces idempotency at the database constraint layer.

## ADR-004: At-Least-Once Delivery with Transactional Outbox & Idempotent Writes
- **Context**: Exactly-once end-to-end across Kafka and an external RDBMS requires complex distributed transactions, while naive dual-writes (commit PostgreSQL then publish to Kafka) risk losing outgoing events if Kafka fails or the pod crashes between DB commit and Kafka publish.
- **Decision**: Configure Kafka consumers with `enable_auto_commit=False` and commit offsets only after PostgreSQL commit. Persist outgoing `grid.telemetry.processed` and `grid.alerts` events into `outbox_events` inside the same PostgreSQL transaction (`TelemetryProcessorWorker._persist_idempotently()`). `OutboxPublisher` (`outbox.py`) claims pending/stale-locked rows (`FOR UPDATE SKIP LOCKED` on PostgreSQL) and publishes to Kafka with bounded backoff. Downstream consumers enforce idempotency via `uq_telemetry_events_event_id` and `uq_alerts_dedup_key`.
- **Consequences**: Eliminates post-commit dual-write event loss while keeping DB locks decoupled from Kafka network I/O. Duplicate deliveries on crash/restart are safely deduplicated at the database constraint layer.

## ADR-005: Partition Key Strategy (`substation_code`)
- **Context**: Anomaly evaluation and substation status transitions benefit from chronological ordering per substation.
- **Decision**: Partition Kafka messages using `key=substation_code` across 5 partitions (matching the 5 baseline substations).
- **Consequences**: All events for a given substation land in the same partition and are processed sequentially by one consumer instance per consumer group.

## ADR-006: Bounded Retries with Jitter and Dead-Letter Queue (`grid.telemetry.dlq`)
- **Context**: Infinite retries block consumer partitions on poison pills; silent drops hide data loss.
- **Decision**: Wrap transient I/O errors in `retry_async()` (bounded exponential backoff with jitter). Route schema errors immediately and transient failures upon retry exhaustion to `grid.telemetry.dlq` using `DLQEnvelope`.
- **Consequences**: Partitions keep progressing during poison-pill events while operators retain full payloads and error context for replay.
