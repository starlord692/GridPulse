# MQTT & Java 21 Grid Connector Architecture

## 1. End-to-End Ingestion Pipeline

```text
Grid Sensor Simulator (Python, paho-mqtt)
  │  Topic: gridpulse/substations/{substation_id}/sensors/{sensor_id}/telemetry
  │  QoS 1, username/password auth
  ▼
Eclipse Mosquitto 2.0.20 (Port 1883)
  │  Persistent session (cleanSession=false), wildcard subscription
  ▼
grid-connector-service (Java 21 + Spring Boot 3.4.1, Port 8004)
  │  1. Jakarta Bean Validation + topic/payload consistency check
  │  2. Canonical TelemetryEventSchema JSON transform (source_service="grid-connector-service")
  │  3. Spring KafkaProducer (acks=all, enable.idempotence=true, key=substation_code)
  │  4. Bounded exponential backoff + jitter (KafkaTelemetryPublisher.java)
  │  5. Synchronous PUBACK only after Kafka send succeeds
  ▼
Apache Kafka KRaft: grid.telemetry.raw
  ▼
Python Telemetry Ingestion -> Telemetry Processor -> PostgreSQL + Outbox -> Alert Service -> API Gateway -> React UI
```

---

## 2. Java Connector Design (`backend/grid-connector-service/`)

| Component | File | Responsibility |
| :--- | :--- | :--- |
| `MqttTelemetrySubscriber` | `src/main/java/com/gridpulse/connector/service/MqttTelemetrySubscriber.java` | `SmartLifecycle`-managed Eclipse Paho v3 client with `automaticReconnect=true`, `cleanSession=false`, QoS 1 subscription, MDC (`correlationId`, `eventId`, `mqttTopic`) logging, and safe invalid-message isolation. |
| `TelemetryTransformService` | `src/main/java/com/gridpulse/connector/service/TelemetryTransformService.java` | Enforces Jakarta Bean Validation (`@AssertTrue simulated`, physical measurement bounds), cross-checks MQTT topic substation/sensor IDs against JSON payload, and outputs canonical `TelemetryEventSchema` JSON (`schema_version="1.0"`). |
| `KafkaTelemetryPublisher` | `src/main/java/com/gridpulse/connector/service/KafkaTelemetryPublisher.java` | Publishes to `grid.telemetry.raw` keyed by `substation_code` with bounded exponential backoff + jitter and Micrometer counters (`connector_kafka_published_total`, `connector_kafka_failures_total`). |
| `ConnectorHealthIndicator` & `ConnectorStatusController` | `health/`, `controller/` | Exposes `/health`, `/ready` (`503` when MQTT disconnected), `/status`, and `/actuator/metrics` (Prometheus). |

---

## 3. MQTT Broker Configuration (`infrastructure/mosquitto/`)

- **Authentication**: `allow_anonymous false` backed by `/tmp/mosquitto_passwd` generated at container boot via `mosquitto_passwd -b` from `MQTT_USERNAME` / `MQTT_PASSWORD` environment variables (no plaintext password files committed to Git).
- **Persistence & QoS**: `persistence true` on `/mosquitto/data/` with `QoS 1` at-least-once delivery and persistent client session `gridpulse-java-connector-01`.
- **Delivery Guarantee**: Because `MqttTelemetrySubscriber.messageArrived()` calls `kafkaPublisher.publishWithRetry()` synchronously before returning to Paho, the broker `PUBACK` is sent only after Kafka acknowledges the record (`acks=all`). If the Java connector crashes after Kafka publish and before `PUBACK`, MQTT redelivers on reconnect and downstream Python `TelemetryProcessorWorker` deduplicates by `event_id`.
