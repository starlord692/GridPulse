# GridPulse Architecture Diagrams

## 1. End-to-End Data Flow Diagram

```mermaid
flowchart LR
    SIM["Grid Sensor Simulator<br/>(Port 8005)"] -->|"1. MQTT QoS 1<br/>substations/{sub}/sensors/{sen}"| MQTT[("Eclipse Mosquitto<br/>(Port 1883)")]
    MQTT -->|"2. Persistent Session"| JAVA["Java 21 Grid Connector<br/>(Spring Boot, Port 8004)"]
    JAVA -->|"3. Canonical Event<br/>key=substation_code"| K_RAW[("Kafka:<br/>grid.telemetry.raw")]
    K_RAW --> ING["Telemetry Ingestion<br/>(Port 8001)"]
    ING -->|"Malformed / Invalid"| K_DLQ[("Kafka:<br/>grid.telemetry.dlq")]
    ING -->|"2. Schema Validated"| K_VAL[("Kafka:<br/>grid.telemetry.validated")]
    K_VAL --> PROC["Telemetry Processor<br/>(Port 8002)"]
    PROC -->|"Retry Exhausted"| K_DLQ
    PROC -->|"3. Atomic Idempotent Write"| PG[("PostgreSQL 16<br/>telemetry_events, readings")]
    PROC -->|"4. Enriched Stream"| K_PROC[("Kafka:<br/>grid.telemetry.processed")]
    PROC -->|"5. Anomaly Findings"| K_ALT[("Kafka:<br/>grid.alerts")]
    PROC -->|"6. Latest Snapshot + Pub/Sub"| REDIS[("Redis 7<br/>Cache & Pub/Sub")]
    K_ALT --> ALT["Alert Service<br/>(Port 8003)"]
    ALT -->|"7. Dedup Write + History"| PG
    ALT -->|"8. alert.created / updated"| REDIS
    REDIS -->|"9. Fan-out"| GW["API Gateway<br/>(Port 8000)"]
    PG -->|"REST Queries"| GW
    GW <-->|"REST + WebSocket /ws/telemetry"| UI["React Ops Dashboard<br/>(Port 5173)"]
    PROM["Prometheus<br/>(Port 9090)"] -->|"/metrics scrape"| GW & ING & PROC & ALT & SIM
    GRAF["Grafana<br/>(Port 3000)"] -->|"PromQL"| PROM
```

---

## 2. Kafka Topic & Partitioning Flow

```mermaid
sequenceDiagram
    autonumber
    participant Sim as Sensor Simulator
    participant Raw as grid.telemetry.raw (5 partitions)
    participant Ing as Telemetry Ingestion
    participant Val as grid.telemetry.validated (5 partitions)
    participant DLQ as grid.telemetry.dlq (3 partitions)
    participant Proc as Telemetry Processor
    participant DB as PostgreSQL
    participant AltTopic as grid.alerts (3 partitions)
    participant AltSvc as Alert Service

    Sim->>Raw: Publish TelemetryEventSchema (key=SUB-NORTH-01)
    Raw->>Ing: Poll message (auto_commit=false)
    alt Malformed JSON or Schema Error
        Ing->>DLQ: Publish DLQEnvelope (topic, partition, offset, error)
        Ing->>Raw: Commit offset
    else Valid Event
        Ing->>Val: Publish ValidatedTelemetryEvent (acks=all, idempotent)
        Ing->>Raw: Commit offset ONLY after publish ack
    end
    Val->>Proc: Poll validated message
    Proc->>DB: BEGIN TX -> Check/Insert telemetry_events (UQ event_id)
    alt Duplicate event_id
        DB-->>Proc: Already exists -> skip reading insert
        Proc->>Val: Commit offset
    else New event_id
        Proc->>DB: Insert telemetry_readings + update substation/sensor -> COMMIT
        Proc->>AltTopic: Publish AlertEventPayload (if WARNING/CRITICAL)
        Proc->>Val: Commit offset
    end
    AltTopic->>AltSvc: Poll alert event
    AltSvc->>DB: Insert alerts (UQ dedup_key) + alert_events -> COMMIT
    AltSvc->>AltTopic: Commit offset
```

---

## 3. PostgreSQL Entity-Relationship Diagram

```mermaid
erDiagram
    USERS {
        uuid id PK
        string username UK
        string full_name
        string hashed_password
        string role
        boolean is_active
    }
    SUBSTATIONS {
        uuid id PK
        string code UK
        string name
        string region
        numeric nominal_voltage_kv
        numeric capacity_mva
        string status
        timestamptz last_telemetry_at
    }
    SENSORS {
        uuid id PK
        uuid substation_id FK
        string sensor_code UK
        string sensor_type
        string bay_name
        string status
        timestamptz last_seen_at
    }
    TELEMETRY_EVENTS {
        uuid id PK
        uuid event_id UK
        string correlation_id
        string substation_code
        string sensor_code
        string severity
        timestamptz event_timestamp
        timestamptz processed_at
    }
    TELEMETRY_READINGS {
        uuid id PK
        uuid telemetry_event_id FK
        uuid substation_id FK
        uuid sensor_id FK
        numeric voltage_kv
        numeric current_a
        numeric frequency_hz
        numeric active_power_mw
        numeric reactive_power_mvar
        numeric power_factor
        numeric temperature_c
        float anomaly_score
        string severity
        timestamptz recorded_at
    }
    ALERTS {
        uuid id PK
        string dedup_key UK
        uuid event_id
        uuid substation_id FK
        uuid sensor_id FK
        string severity
        string category
        string status
        string title
        timestamptz triggered_at
        timestamptz acknowledged_at
        timestamptz resolved_at
    }
    ALERT_EVENTS {
        uuid id PK
        uuid alert_id FK
        string previous_status
        string new_status
        string actor
        text note
        timestamptz occurred_at
    }
    SIMULATION_SESSIONS {
        uuid id PK
        string scenario
        float interval_seconds
        int random_seed
        string status
        int events_emitted
    }
    AUDIT_LOGS {
        uuid id PK
        string actor_username
        string actor_role
        string action
        string resource_type
        string resource_id
        json detail
        timestamptz created_at
    }

    SUBSTATIONS ||--o{ SENSORS : "contains"
    TELEMETRY_EVENTS ||--o| TELEMETRY_READINGS : "records"
    SUBSTATIONS ||--o{ TELEMETRY_READINGS : "generates"
    SENSORS ||--o{ TELEMETRY_READINGS : "measures"
    SUBSTATIONS ||--o{ ALERTS : "raises"
    SENSORS ||--o{ ALERTS : "triggers"
    ALERTS ||--o{ ALERT_EVENTS : "tracks_lifecycle"
```
