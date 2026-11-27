# GridPulse API Reference

Interactive OpenAPI / Swagger UI is served by the API Gateway at `http://localhost:8000/docs`.

## 1. Authentication & Security

| Method | Endpoint | Auth / Role | Description |
| :--- | :--- | :--- | :--- |
| `POST` | `/api/v1/auth/login` | Public | Authenticate with username/password; returns JWT Bearer token |
| `GET` | `/api/v1/auth/me` | Any authenticated | Returns current user profile and role |
| `POST` | `/api/v1/auth/users` | `admin` | Create a new user account (audited) |
| `GET` | `/api/v1/audit-logs` | `admin` | Retrieve security and operational audit trail |

## 2. Grid Telemetry, Substations & Sensors

| Method | Endpoint | Auth / Role | Description |
| :--- | :--- | :--- | :--- |
| `GET` | `/api/v1/overview` | Any authenticated | Aggregate KPIs: substations, sensors, rate, active/critical alerts, avg frequency |
| `GET` | `/api/v1/substations` | Any authenticated | List all substations with latest persisted reading |
| `POST` | `/api/v1/substations` | `admin` | Register a new substation (audited) |
| `GET` | `/api/v1/substations/{code}` | Any authenticated | Substation detail, sensors, last 40 readings, and recent alerts |
| `GET` | `/api/v1/sensors` | Any authenticated | Sensor fleet inventory (filterable by `substation_code`) |
| `GET` | `/api/v1/telemetry` | Any authenticated | Historical readings (`substation_code`, `sensor_code`, `severity`, `limit`) |

## 3. Alert Management

| Method | Endpoint | Auth / Role | Description |
| :--- | :--- | :--- | :--- |
| `GET` | `/api/v1/alerts` | Any authenticated | List alerts (`status`, `severity`, `substation_code`, `limit`) with transition history |
| `POST` | `/api/v1/alerts/{id}/acknowledge` | `admin`, `operator` | Transition `OPEN -> ACKNOWLEDGED` via Alert Service (audited) |
| `POST` | `/api/v1/alerts/{id}/resolve` | `admin`, `operator` | Transition `OPEN/ACKNOWLEDGED -> RESOLVED` via Alert Service (audited) |

## 4. Observability & Health Probes

All backend services expose:
- `GET /health` — Liveness probe (`200 OK` if process is responsive).
- `GET /ready` — Dependency-aware readiness probe (`200 OK` when essential DB/Kafka dependencies are connected, `503 Service Unavailable` otherwise).
- `GET /metrics` — Prometheus text exposition format.

API Gateway additionally exposes:
- `GET /api/v1/observability` — Aggregates PostgreSQL, Redis, and downstream service `/ready` + `/status` probes.

## 5. Simulation Controls (Simulation Environment Only)

| Method | Endpoint | Auth / Role | Description |
| :--- | :--- | :--- | :--- |
| `GET` | `/api/v1/simulation/status` | Any authenticated | Current simulator state, scenario, rate, seed, and emitted count |
| `POST` | `/api/v1/simulation/start` | `admin`, `operator` | Start continuous telemetry emission |
| `POST` | `/api/v1/simulation/stop` | `admin`, `operator` | Pause continuous telemetry emission |
| `POST` | `/api/v1/simulation/configure` | `admin`, `operator` | Change scenario, interval (`0.2–60s`), seed, or target substation |
| `POST` | `/api/v1/simulation/inject` | `admin`, `operator` | Emit a controlled anomaly burst for a target substation |

## 6. Real-Time WebSocket Stream

- **Endpoint**: `ws://localhost:8000/ws/telemetry?token=<JWT>`
- **Server -> Client Event Types**:
  - `system.connected`: Handshake confirmation.
  - `telemetry.reading`: Persisted reading broadcast from `telemetry-processor` via Redis Pub/Sub.
  - `alert.created`: New alert notification from `alert-service`.
  - `alert.updated`: Alert acknowledgement/resolution notification from `alert-service`.
- **Client -> Server**: Send `"ping"` for keepalive `"system.pong"`.
