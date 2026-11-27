# GridPulse Testing Strategy, Load Testing & Security

## 1. Multi-Layer Testing Architecture

1. **Unit & Reliability Failure Tests (`tests/unit/`)**:
   - `test_schemas_and_serialization.py`: Pydantic v2 bounds, `simulated=True` invariant, JSON roundtrip, `DLQEnvelope`.
   - `test_anomaly_detection.py`: Deterministic threshold classification (`NORMAL`, `WARNING`, `CRITICAL`) and anomaly scoring.
   - `test_simulator_engine.py`: Seeded PRNG reproducibility, 5 substations × 3 sensors, 3-phase balanced power equations, targeted anomaly injection.
   - `test_security_and_auth.py`: `bcrypt` password hashing, JWT signing/verification, invalid signature rejection.
   - `test_reliability_and_dlq.py`: Exponential backoff + jitter recovery, retry exhaustion, `NonRetryableError` bypass, graceful shutdown.
   - `test_ingestion_pipeline.py`: Malformed JSON and schema validation errors routed to DLQ; valid events forwarded with `substation_code` key.
   - `test_processor_and_alert_lifecycle.py`: Uses real SQLAlchemy 2.x transactions against isolated SQLite temp DB to verify **duplicate Kafka event idempotency**, **transient DB error recovery**, **DB retry exhaustion -> DLQ**, **alert deduplication**, and **explicit alert state machine transitions (`OPEN -> ACKNOWLEDGED -> RESOLVED`)**.

2. **Contract Tests (`tests/contract/`)**:
   - `test_api_and_kafka_contracts.py`: Exercises FastAPI `TestClient` against real SQLite temp DB + intentionally unreachable Redis (`6399`) to prove graceful Redis degradation, `401` unauthenticated rejection, `403` RBAC enforcement, `201` admin actions, and `audit_logs` persistence.

3. **Integration & E2E Tests (`tests/integration/`, `tests/end-to-end/`)**:
   - Gated on `RUN_LIVE_INFRA_TESTS=1` so they execute against real PostgreSQL 16, Redis 7, and Apache Kafka 3.9 KRaft (in Docker Compose or GitHub Actions service containers).

---

## 2. Load Testing (`scripts/locustfile.py`)

Locust simulates concurrent GridPulse operators polling `/api/v1/overview`, `/api/v1/telemetry`, `/api/v1/substations`, `/api/v1/alerts`, and `/api/v1/observability`:

```bash
.venv/Scripts/python.exe -m locust -f scripts/locustfile.py \
  --host http://localhost:8000 \
  --users 25 \
  --spawn-rate 5 \
  --run-time 60s \
  --headless
```

During a load run, correlate Locust's RPS / p95 API latency / error rate with Prometheus metrics (`telemetry_events_received_total`, `telemetry_events_processed_total`, `kafka_consumer_lag`, and `telemetry_processing_duration_seconds`).

---

## 3. Security Controls

- **Password Storage**: `bcrypt` with per-password random salt (`rounds=12`).
- **Authentication & RBAC**: Signed JWT (`HS256`) with explicit expiry; endpoints enforce `admin`, `operator`, and `viewer` roles.
- **Request Protection**: 1 MiB body size guard middleware (`413 Payload Too Large`), strict Pydantic v2 `extra="forbid"` schemas on telemetry payloads, restricted CORS origins.
- **Rate Limiting**: Redis-backed sliding/fixed window counter per user + client IP (`RATE_LIMIT_REQUESTS_PER_MINUTE`).
- **Audit Trail**: Sensitive mutations (login, user creation, substation creation, alert ack/resolve, simulator control) append immutable rows to `audit_logs`.
- **Secrets Hygiene**: `.env` is gitignored; `.env.example` and `02-secrets-template.yaml` hold placeholders only.
