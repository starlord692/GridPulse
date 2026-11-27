# GridPulse System & Component Architecture

## 1. High-Level System Architecture

GridPulse separates **real-time ingestion and stream processing** from **synchronous operator queries and command control**:

1. **Grid Sensor Simulator (`simulator`, port 8005)**
   - Emulates 5 regional substations (`SUB-NORTH-01` through `SUB-CENTRAL-05`), each equipped with 3 PMU / transformer monitoring sensors (15 sensors total).
   - Computes balanced 3-phase active power \( P = \sqrt{3} \cdot V_{\text{kV}} \cdot I_{\text{A}} \cdot \text{PF} / 1000 \) and reactive power \( Q = P \cdot \tan(\arccos(\text{PF})) \) using a deterministic seeded PRNG (`random.Random(seed)`).
   - Publishes `TelemetryEventSchema` JSON over **MQTT QoS 1** (`gridpulse/substations/{substation_code}/sensors/{sensor_code}/telemetry` via `GridMqttPublisher`, default in Docker Compose & Kubernetes) or directly to Kafka (`SIMULATOR_TRANSPORT_MODE=kafka|mqtt|both`).

2. **Java Grid Connector Service (`grid-connector-service`, port 8004)**
   - Java 21 + Spring Boot 3.4.1 edge/protocol bridge subscribing to Eclipse Mosquitto (`gridpulse/substations/+/sensors/+/telemetry`, QoS 1, persistent session `cleanSession=false`).
   - Validates payloads with Jakarta Bean Validation, enforces topic-to-payload consistency, transforms into canonical GridPulse `TelemetryEventSchema` (`source_service="grid-connector-service"`), and publishes to Kafka topic `grid.telemetry.raw` (`acks=all`, `enable.idempotence=true`, `key=substation_code`) with bounded retries before MQTT `PUBACK`.

3. **Telemetry Ingestion Service (`telemetry-ingestion`, port 8001)**
   - Stateless Kafka consumer group (`gridpulse-ingestion-group`) reading `grid.telemetry.raw`.
   - Enforces strict JSON decoding and Pydantic v2 schema validation (`simulated=True`, physical range bounds, UUID `event_id`).
   - Invalid/malformed messages are **never silently dropped** — they are wrapped in a `DLQEnvelope` with topic/partition/offset/error diagnostics and routed to `grid.telemetry.dlq`.
   - Valid events are enriched with `ingested_at` and published to `grid.telemetry.validated` using bounded retries before manual Kafka offset commit.

3. **Telemetry Processor Service (`telemetry-processor`, port 8002)**
   - Stateful stream processor (`gridpulse-processor-group`) reading `grid.telemetry.validated`.
   - Runs deterministic, explainable anomaly rules (`gridpulse_shared/anomaly.py`) evaluating voltage deviation %, frequency drift Hz, equipment temperature °C, and power factor degradation.
   - Executes an atomic PostgreSQL transaction (`TelemetryProcessorWorker._persist_idempotently()`) inserting `telemetry_events` (deduplicated via unique `event_id`), `telemetry_readings`, updating `substations.status` / `sensors.status`, and writing `outbox_events` for `grid.telemetry.processed` and `grid.alerts`.
   - An independent `OutboxPublisher` (`backend/telemetry-processor/app/outbox.py`) claims pending/stale-locked rows (`FOR UPDATE SKIP LOCKED` on PostgreSQL) without holding database locks over network calls, publishes to Kafka with bounded exponential backoff + jitter, and routes permanently failed outbox items to `grid.telemetry.dlq`.
   - Updates Redis latest-snapshot cache and publishes live WebSocket updates via Redis Pub/Sub (`gridpulse:ws:events`).

4. **Alert Service (`alert-service`, port 8003)**
   - Consumes `grid.alerts` (`gridpulse-alert-group`).
   - Enforces idempotent alert creation via `alerts.dedup_key = "{event_id}:{category}"`.
   - Manages explicit state transitions (`OPEN -> ACKNOWLEDGED -> RESOLVED` or `OPEN -> RESOLVED`) via REST endpoints, recording every transition in `alert_events` and broadcasting updates via Redis Pub/Sub.

5. **API Gateway (`api-gateway`, port 8000)**
   - Central entry point for the React frontend and external API clients.
   - Handles JWT authentication, RBAC (`admin`, `operator`, `viewer`), Redis-backed rate limiting, 1 MiB request-size enforcement, and audit logging (`audit_logs`).
   - Serves historical telemetry/substation/alert queries from PostgreSQL, proxies alert transitions to `alert-service` and simulation control commands to `simulator`, aggregates `/ready` & `/status` across downstream microservices, and maintains WebSocket `/ws/telemetry` connections backed by Redis Pub/Sub.

---

## 2. Anomaly Detection Simulation Assumptions

> **Disclaimer:** These thresholds are configurable software simulation rules (`backend/shared/gridpulse_shared/config.py`) designed to demonstrate multi-severity alerting. They are **not** real utility protection relay settings.

| Metric | Nominal Value | Warning Threshold | Critical Threshold |
| :--- | :--- | :--- | :--- |
| Bus Voltage | `13.80 kV` | `±5.0%` (`<13.11` or `>14.49 kV`) | `±10.0%` (`<12.42` or `>15.18 kV`) |
| Grid Frequency | `60.000 Hz` | `±0.30 Hz` (`<59.70` or `>60.30 Hz`) | `±0.60 Hz` (`<59.40` or `>60.60 Hz`) |
| Equipment Temp | `45–65 °C` | `>= 75.0 °C` | `>= 90.0 °C` |
| Power Factor | `0.93–0.985` | `<= 0.88` | `<= 0.82` |

---

## 3. Consistency Boundaries & Trade-Offs

- **Delivery Guarantee**: At-least-once Kafka delivery (`enable_auto_commit=False`, manual offset commit after DB transaction commit) paired with **Transactional Outbox** (`outbox_events` + `OutboxPublisher`) and idempotent PostgreSQL writes (`uq_telemetry_events_event_id`, `uq_alerts_dedup_key`, `uq_outbox_aggregate_topic_type`).
- **Why Transactional Outbox instead of dual-write?**: Publishing to Kafka outside the DB transaction can lose downstream `grid.telemetry.processed` and `grid.alerts` events if the worker crashes or Kafka is unreachable right after DB commit—especially if redelivery hits DB deduplication (`not inserted`) and commits the Kafka offset. Writing outgoing Kafka payloads into `outbox_events` inside the same ACID transaction eliminates that dual-write gap.
- **Why not distributed 2PC / XA transactions?**: Cross-system two-phase commit between Kafka and PostgreSQL introduces severe availability coupling and coordinator overhead.
- **Redis Failure Mode**: Redis is strictly a low-latency cache, rate-limit store, and WebSocket Pub/Sub bus. If Redis becomes unavailable, REST APIs and persistence continue operating against PostgreSQL without dropping telemetry.
