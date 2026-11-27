# GridPulse Deployment & Kubernetes Guide

## 1. Local Docker Compose Deployment

### Prerequisites
- Docker Engine `>= 24.x` with Docker Compose v2 (`docker compose version`)
- Available ports: `5173` (UI), `8000` (API Gateway, configurable via `API_GATEWAY_HOST_PORT`), `8001–8005`, `1883` (Mosquitto MQTT), `5432` (PostgreSQL), `6379` (Redis), `9092` (Kafka), `9090` (Prometheus), `3000` (Grafana).

### Startup Sequence
```bash
cp .env.example .env
docker compose up -d --build
```

What happens automatically:
1. `postgres`, `redis`, `mosquitto` (Eclipse Mosquitto 2.0.20 with `mosquitto_passwd` auth), and `kafka` (Apache Kafka 3.9.0 in KRaft mode) start and pass healthchecks.
2. `kafka-init` runs `infrastructure/kafka/init-topics.sh` to create all 5 topics with explicit partition counts and retention policies.
3. `db-migrate` runs `alembic upgrade head` (`0001_initial_schema` -> `0002_outbox_events`) against PostgreSQL.
4. `grid-connector-service` (Java 21 Spring Boot), `api-gateway`, `telemetry-ingestion`, `telemetry-processor`, `alert-service`, `simulator` (`SIMULATOR_TRANSPORT_MODE=mqtt`), `frontend`, `prometheus`, and `grafana` start cleanly.

---

## 2. Local Kubernetes Deployment (Kind / Minikube)

### Security Design
- PostgreSQL, Redis, and Kafka use `ClusterIP` Services and are **never** exposed via Ingress or LoadBalancer.
- Secrets are defined via a template (`infrastructure/kubernetes/02-secrets-template.yaml`) and must be populated out-of-band before applying.
- All application workloads specify CPU/memory `requests` and `limits`, `livenessProbe`, and `readinessProbe`.

### Deploying to Kind or Minikube

1. **Build and load local images** (example using Kind):
   ```bash
   docker build -f infrastructure/docker/Dockerfile.api-gateway -t gridpulse/api-gateway:1.0.0 .
   docker build -f infrastructure/docker/Dockerfile.telemetry-ingestion -t gridpulse/telemetry-ingestion:1.0.0 .
   docker build -f infrastructure/docker/Dockerfile.telemetry-processor -t gridpulse/telemetry-processor:1.0.0 .
   docker build -f infrastructure/docker/Dockerfile.alert-service -t gridpulse/alert-service:1.0.0 .
   docker build -f infrastructure/docker/Dockerfile.simulator -t gridpulse/simulator:1.0.0 .
   docker build -f infrastructure/docker/Dockerfile.frontend -t gridpulse/frontend:1.0.0 .

   kind load docker-image gridpulse/api-gateway:1.0.0 gridpulse/telemetry-ingestion:1.0.0 \
     gridpulse/telemetry-processor:1.0.0 gridpulse/alert-service:1.0.0 \
     gridpulse/simulator:1.0.0 gridpulse/frontend:1.0.0
   ```

2. **Validate manifests offline**:
   ```bash
   kubectl kustomize infrastructure/kubernetes
   ```

3. **Apply manifests** (after customizing `02-secrets-template.yaml`):
   ```bash
   kubectl apply -k infrastructure/kubernetes
   kubectl -n gridpulse get pods
   ```

4. **Helm Chart Option**:
   ```bash
   helm upgrade --install gridpulse infrastructure/helm/gridpulse --namespace gridpulse --create-namespace
   ```

### Live Verification Notes (Minikube & Helm)
- **Minikube (`v1.39.0`, Kubernetes `v1.37.0`)**: Verified full live deployment in namespace `gridpulse` with PVCs `Bound`, `gridpulse-kafka-init` & `gridpulse-db-migrate` Jobs `Completed`, all 10 Deployments/StatefulSet (`mosquitto`, `grid-connector-service`, `simulator`, `telemetry-ingestion`, `telemetry-processor`, `alert-service`, `api-gateway`, `frontend`, `postgres`, `redis`, `kafka`) `Running`, deployment scaling (`2 -> 3 -> 2`), and pod restart recovery (`kubectl delete pod -l app=grid-connector-service`).
- **Kubernetes Hardening Lessons Verified Live**:
  - `enableServiceLinks: false` + `Settings.parse_k8s_service_port` prevent Kubernetes auto-injected `<SERVICE>_PORT=tcp://...` variables from breaking Pydantic integer port parsing.
  - Numeric non-root `USER 1001` (backend/Java) and `USER 101` (frontend) are required for `securityContext.runAsNonRoot: true`.
- **Helm (`v4.3.2`)**: `helm lint infrastructure/helm/gridpulse` and `helm template gridpulse infrastructure/helm/gridpulse` both pass cleanly (`0` warnings, `0` errors).
