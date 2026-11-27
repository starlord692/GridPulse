# Technical Interview Preparation Guide (GridPulse)

Use this guide to walk interviewers through concrete code, trade-offs, and failure-recovery behavior implemented in GridPulse.

---

## 1. Architecture & Service Boundaries

**Q: Why did you separate `telemetry-ingestion`, `telemetry-processor`, and `alert-service` instead of putting everything inside `api-gateway`?**
- **Reference**: `backend/telemetry-ingestion/app/processor.py`, `backend/telemetry-processor/app/worker.py`, `backend/alert-service/app/service.py`, `backend/api-gateway/app/main.py`.
- **Explanation**:
  - `telemetry-ingestion` is stateless and CPU/schema-validation bound; it absorbs raw Kafka spikes and quarantines malformed payloads into `grid.telemetry.dlq` before they ever touch PostgreSQL.
  - `telemetry-processor` is I/O and transaction bound (PostgreSQL writes + anomaly evaluation).
  - `alert-service` owns the stateful alert lifecycle (`OPEN -> ACKNOWLEDGED -> RESOLVED`) and prevents duplicate alerts independently of telemetry storage.
  - `api-gateway` stays responsive for operator queries and WebSocket fan-out even if downstream Kafka consumers experience lag.

---

## 2. Apache Kafka & Streaming Guarantees

**Q: How does GridPulse guarantee message ordering, avoid dual-write event loss, and prevent duplicate database rows on consumer restart?**
- **Reference**: `backend/shared/gridpulse_shared/kafka_client.py`, `backend/telemetry-processor/app/worker.py`, `backend/telemetry-processor/app/outbox.py`, `backend/shared/gridpulse_shared/models.py`.
- **Explanation**:
  - **Ordering**: `GridKafkaProducer.publish()` sets `key=substation_code.encode("utf-8")` with `acks="all"` and `enable_idempotence=True`. Kafka hashes the key so all events for e.g. `SUB-NORTH-01` route to the same partition in order.
  - **Transactional Outbox (No Dual-Write Gap)**: `TelemetryProcessorWorker._persist_idempotently()` atomically commits `TelemetryEvent`, `TelemetryReading`, AND `OutboxEvent` rows (`grid.telemetry.processed` + `grid.alerts`) in a single PostgreSQL transaction. `OutboxPublisher` then polls and claims batches using `FOR UPDATE SKIP LOCKED` (on PostgreSQL) plus lease recovery (`locked_at <= stale_cutoff`), publishes to Kafka with bounded backoff, and marks rows `PUBLISHED` (or `DEAD_LETTERED` -> DLQ after `max_retries`).
  - **Delivery & Idempotency**: `GridKafkaConsumer` disables auto-commit (`enable_auto_commit=False`) and calls `commit_record(record)` **only after** the DB transaction commits. Redeliveries are safely deduplicated via `uq_telemetry_events_event_id` and `uq_alerts_dedup_key`.

**Q: Why not claim "exactly-once end-to-end"?**
- Because Kafka transactions only cover Kafka-to-Kafka atomic writes; writing to PostgreSQL and publishing to Redis/Kafka spans external systems. Designing for **at-least-once delivery + idempotent DB writes** is honest, simpler, and resilient.

---

## 3. Distributed Failure & Recovery Scenarios

**Q: What happens if a malformed JSON message arrives on `grid.telemetry.raw`?**
- In `IngestionPipeline.handle_raw_bytes()`, `deserialize_json()` or `TelemetryEventSchema.model_validate()` raises an exception. It increments `telemetry_events_failed_total` and `dlq_events_total`, wraps the raw payload + topic/partition/offset/error into `DLQEnvelope`, publishes it to `grid.telemetry.dlq`, and commits the offset so the partition never stalls on a poison pill.

**Q: What happens if PostgreSQL is temporarily unreachable while `telemetry-processor` is consuming?**
- `TelemetryProcessorWorker.process_payload()` wraps `_persist_idempotently()` in `retry_async()` (`backend/shared/gridpulse_shared/reliability.py`) with bounded exponential backoff and jitter (`0.5x–1.0x` cap). If PostgreSQL recovers within the retry budget, processing succeeds seamlessly. If retries are exhausted (`RetryExhaustedError`), the event is routed to `grid.telemetry.dlq` with `retry_count` preserved, and `/ready` returns `503 Service Unavailable` because `db_manager.check_health()` fails.

**Q: What happens if Redis goes down?**
- `GridRedisClient` catches `RedisError` and degrades gracefully: telemetry persistence in PostgreSQL and Kafka processing continue uninterrupted; rate-limiting returns `None` (fail-open for availability), and `/ready` reports `redis` unhealthy in dependency details without crashing the pipeline.

---

## 4. Kubernetes, Networking & Security

**Q: How are databases and Kafka protected in Kubernetes?**
- Look at `infrastructure/kubernetes/03-postgres.yaml`, `04-redis.yaml`, `05-kafka.yaml`, and `07-hpa-ingress.yaml`: PostgreSQL, Redis, and Kafka use internal `ClusterIP` Services (`postgres.gridpulse.svc.cluster.local:5432`, etc.) and are **never** referenced by `Ingress`. Only `frontend` (`/`) and `api-gateway` (`/api`, `/ws`) are exposed through Ingress.

**Q: How are credentials and permissions handled?**
- Passwords are salted and hashed with `bcrypt` (`security.py`). JWTs enforce `admin`, `operator`, and `viewer` RBAC via `require_roles()`. Secrets live in `.env` (gitignored) or Kubernetes `Secret` templates (`02-secrets-template.yaml`), never hardcoded in source files.

---

## 5. Java 21 Spring Boot & MQTT Protocol Bridge

**Q: Why is there a Java 21 Spring Boot connector in front of Kafka?**
- **Reference**: `backend/grid-connector-service/src/main/java/com/gridpulse/connector/service/MqttTelemetrySubscriber.java`, `TelemetryTransformService.java`, `KafkaTelemetryPublisher.java`.
- **Explanation**: Field substation gateways and lightweight IoT sensors commonly speak MQTT over constrained links rather than directly running heavy Kafka clients. `grid-connector-service` bridges Eclipse Mosquitto (`gridpulse/substations/+/sensors/+/telemetry`, QoS 1, persistent session `cleanSession=false`) into Kafka `grid.telemetry.raw`, performing Jakarta Bean Validation, topic-vs-payload verification, and canonical `TelemetryEventSchema` normalization while keeping MQTT `PUBACK` synchronous with Kafka `acks=all` acknowledgment.

**Q: What two subtle Kubernetes bugs did you encounter and fix during live Minikube deployment?**
- **Reference**: `backend/shared/gridpulse_shared/config.py` (`parse_k8s_service_port`), `infrastructure/docker/Dockerfile.*`, `infrastructure/kubernetes/05c-mosquitto-and-connector.yaml`.
- **Explanation**:
  1. **Service-Link Env Collision**: Kubernetes injects `<SERVICE>_PORT="tcp://ip:port"` for every ClusterIP Service in the namespace, colliding with Pydantic's `api_gateway_port: int` settings. Solved via `enableServiceLinks: false` on PodSpecs and a defensive `parse_k8s_service_port` validator in `Settings`.
  2. **Non-Numeric `USER` with `runAsNonRoot: true`**: Kubelet refuses `runAsNonRoot: true` when Dockerfiles use `USER gridpulse` instead of numeric UID (`USER 1001` / `USER 101`). Solved by pinning numeric UIDs across all Dockerfiles.
