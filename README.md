# GridPulse — Cloud-Native Real-Time Grid Telemetry & Monitoring Platform

> **SAFETY & SIMULATION DISCLAIMER:** GridPulse is a **software simulation and educational engineering portfolio project**. It generates synthetic electrical telemetry using a seeded Python simulator (`simulator/gridpulse_simulator/engine.py`) and **never** connects to, controls, or issues commands to real electrical-grid infrastructure, SCADA equipment, substations, or industrial control systems.

GridPulse models an enterprise-grade, event-driven electricity substation telemetry platform built with **FastAPI**, **Apache Kafka (KRaft mode)**, **PostgreSQL**, **Redis**, **Prometheus**, **Grafana**, **Docker Compose**, **Kubernetes/Helm**, and a **React + TypeScript** mission-control dashboard.

---

## Key Capabilities

- **Java 21 & MQTT Edge Ingestion**: `grid-connector-service` (Spring Boot 3.4.1, Eclipse Paho MQTT v3, Spring Kafka, Jakarta Validation) bridges Eclipse Mosquitto (`gridpulse/substations/{substation_id}/sensors/{sensor_id}/telemetry`, QoS 1) into Kafka `grid.telemetry.raw`.
- **Event-Driven Microservices**: Six independently deployable services (`simulator`, `grid-connector-service`, `telemetry-ingestion`, `telemetry-processor`, `alert-service`, `api-gateway`) plus Eclipse Mosquitto and a React TypeScript frontend.
- **Real Kafka Streaming (KRaft)**: Partitioned topics (`grid.telemetry.raw`, `grid.telemetry.validated`, `grid.telemetry.processed`, `grid.alerts`, `grid.telemetry.dlq`) keyed by `substation_code` for per-substation ordering.
- **Distributed Reliability**:
  - At-least-once consumption (`enable_auto_commit=False`) with manual offset commits **only after** persistence/publish succeeds.
  - Idempotent PostgreSQL ingestion (`telemetry_events.event_id` unique constraint) and alert deduplication (`alerts.dedup_key` unique constraint).
  - Bounded exponential backoff with jitter (`retry_async`) and dead-letter queue (`DLQEnvelope`) routing for malformed payloads and exhausted retries.
  - Dependency-aware `/ready` probes and graceful shutdown coordinators.
- **Observability**: Structured JSON logs with `correlation_id` & `event_id`, Prometheus `/metrics` endpoints across all services, and 5 pre-provisioned Grafana dashboards.
- **Security**: `bcrypt` password hashing, JWT authentication, RBAC (`admin`, `operator`, `viewer`), CORS restrictions, payload size limits, Redis-backed rate limiting, and immutable `audit_logs`.

---

## Repository Structure

```text
GridPulse/
├── backend/
│   ├── shared/                 # Config, Pydantic v2 schemas, SQLAlchemy 2.x models, Alembic, Kafka, Redis, reliability
│   ├── api-gateway/            # REST API, JWT/RBAC, WebSocket Pub/Sub fan-out, service health aggregator
│   ├── telemetry-ingestion/    # Kafka consumer (raw -> validated / dlq)
│   ├── telemetry-processor/    # Anomaly rules, atomic PG persistence, Redis snapshot, alert producer
│   ├── alert-service/          # Alert deduplication & validated OPEN -> ACKNOWLEDGED -> RESOLVED lifecycle
│   └── requirements/           # Pinned Python dependencies
├── simulator/                  # Seeded 3-phase grid sensor simulator + control plane
├── frontend/                   # React 18 + TypeScript + Vite + Tailwind + Zustand + TanStack Query + Recharts
├── infrastructure/
│   ├── docker/                 # Non-root Dockerfiles & Nginx config
│   ├── kafka/                  # KRaft topic creation script
│   ├── kubernetes/             # Namespace, ConfigMap, Secret template, Deployments, StatefulSets, HPA, Ingress
│   ├── helm/gridpulse/         # Parameterized Helm chart
│   ├── prometheus/             # Scrape config & alert rules
│   └── grafana/                # Provisioned datasources & 5 dashboards
├── tests/
│   ├── unit/                   # Fast isolated unit & reliability failure tests
│   ├── contract/               # API Gateway auth/RBAC & schema contracts
│   ├── integration/            # Live PG/Redis/Kafka integration tests
│   └── end-to-end/             # Full pipeline verification
├── docs/                       # Architecture, Mermaid diagrams, API, Deployment, Testing, ADRs, Interview Prep
├── scripts/                    # Locust load test & startup helpers
├── .github/workflows/          # PR CI, Integration CI, Security scan
├── docker-compose.yml
├── pyproject.toml
├── Makefile
└── .env.example
```

---

## Quick Start (Docker Compose)

1. **Create environment configuration**:
   ```bash
   cp .env.example .env
   ```
2. **Start the full stack** (requires Docker & Docker Compose):
   ```bash
   docker compose up -d --build
   ```
3. **Access interfaces**:
   - **Operations Dashboard**: `http://localhost:5173`
   - **API Gateway & OpenAPI Docs**: `http://localhost:8000/docs`
   - **Prometheus**: `http://localhost:9090`
   - **Grafana**: `http://localhost:3000`
   - Default local demo credentials are configured in `.env.example` (`operator@gridpulse.local` / `admin@gridpulse.local`).

---

## Development & Verification Commands

```bash
# Python lint & formatting
.venv/Scripts/python.exe -m ruff check backend simulator tests scripts
.venv/Scripts/python.exe -m ruff format --check backend simulator tests scripts

# Static type checking (per service)
MYPYPATH=backend/shared .venv/Scripts/python.exe -m mypy backend/shared simulator
MYPYPATH=backend/shared .venv/Scripts/python.exe -m mypy backend/api-gateway
MYPYPATH=backend/shared .venv/Scripts/python.exe -m mypy backend/telemetry-ingestion
MYPYPATH=backend/shared .venv/Scripts/python.exe -m mypy backend/telemetry-processor
MYPYPATH=backend/shared .venv/Scripts/python.exe -m mypy backend/alert-service

# Unit & contract tests
.venv/Scripts/python.exe -m pytest tests/unit tests/contract -v

# Frontend lint & production build
cd frontend && npm run lint && npm run build

# Live infrastructure integration & E2E tests (requires running PG, Redis, Kafka)
RUN_LIVE_INFRA_TESTS=1 .venv/Scripts/python.exe -m pytest tests/integration tests/end-to-end -v
```

---

## Documentation Index

- [GE Vernova Skill Evidence Matrix](docs/GE_VERNOVA_SKILL_EVIDENCE.md)
- [MQTT & Java 21 Grid Connector Architecture](docs/architecture/mqtt-and-java-connector.md)
- [System & Component Architecture](docs/architecture/system-architecture.md)
- [Mermaid Diagrams (Data Flow, Kafka Flow, ER Diagram)](docs/diagrams/architecture-diagrams.md)
- [REST & WebSocket API Reference](docs/api/api-reference.md)
- [Deployment & Kubernetes Guide](docs/deployment/deployment-guide.md)
- [Monitoring & Troubleshooting Guide](docs/deployment/monitoring-and-troubleshooting.md)
- [Testing, Load Testing & Security](docs/testing/testing-and-security.md)
- [Architecture Decision Records (ADRs)](docs/decisions/ADRs.md)
- [Technical Interview Preparation](docs/interview-preparation/interview-guide.md)
