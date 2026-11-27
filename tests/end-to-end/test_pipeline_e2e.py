import asyncio
import importlib.util
import os
import sys
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient
from gridpulse_shared.config import Settings
from gridpulse_shared.database import DatabaseManager, seed_initial_data
from gridpulse_shared.models import Alert, OutboxEvent, TelemetryEvent, TelemetryReading
from gridpulse_shared.redis_client import GridRedisClient
from gridpulse_shared.schemas import SimulationScenario
from sqlalchemy import func, select

from gridpulse_simulator.engine import GridSimulatorEngine, SimulatorConfig


def _load_mod(alias: str, path: Path) -> Any:
    spec = importlib.util.spec_from_file_location(alias, str(path))
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[alias] = mod
    spec.loader.exec_module(mod)
    return mod


ROOT = Path(__file__).resolve().parents[2]
GATEWAY_PATH = str(ROOT / "backend" / "api-gateway")
if GATEWAY_PATH not in sys.path:
    sys.path.insert(0, GATEWAY_PATH)

from app.deps import gateway_state  # noqa: E402
from app.main import app as gateway_app  # noqa: E402
from app.main import ws_manager  # noqa: E402

ingestion_mod = _load_mod(
    "e2e_ingestion_mod", ROOT / "backend" / "telemetry-ingestion" / "app" / "processor.py"
)
processor_mod = _load_mod(
    "e2e_processor_mod", ROOT / "backend" / "telemetry-processor" / "app" / "worker.py"
)
outbox_mod = _load_mod(
    "e2e_outbox_mod", ROOT / "backend" / "telemetry-processor" / "app" / "outbox.py"
)
alert_mod = _load_mod("e2e_alert_mod", ROOT / "backend" / "alert-service" / "app" / "service.py")


class InMemoryTopicBus:
    """In-process Kafka topic + Redis Pub/Sub bridge for deterministic E2E pipeline tests."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.topics: dict[str, list[tuple[str | None, dict[str, Any]]]] = {
            settings.kafka_topic_raw: [],
            settings.kafka_topic_validated: [],
            settings.kafka_topic_processed: [],
            settings.kafka_topic_alerts: [],
            settings.kafka_topic_dlq: [],
        }

    @property
    def is_connected(self) -> bool:
        return True

    async def publish(
        self, topic: str, payload: dict[str, Any], key: str | None = None, **_kwargs: Any
    ) -> None:
        self.topics.setdefault(topic, []).append((key, payload))

    async def publish_dlq(self, **kwargs: Any) -> None:
        self.topics[self.settings.kafka_topic_dlq].append((kwargs.get("message_key"), kwargs))


class WsForwardingRedis:
    def __init__(self, manager: Any) -> None:
        self.manager = manager

    async def set_json(self, _k: str, _v: dict[str, Any], ttl_seconds: int = 120) -> bool:
        return True

    async def publish_ws_event(self, event_type: str, data: dict[str, Any]) -> bool:
        await self.manager.broadcast({"type": event_type, "data": data})
        return True


@pytest.mark.e2e
async def test_inprocess_full_pipeline_normal_anomaly_dedup_and_ws(tmp_path: Path) -> None:
    """Full E2E: Simulator -> Ingestion -> Processor -> DB/Outbox -> Alert -> Gateway & WS."""
    import json

    db_file = tmp_path / "e2e_pipeline.sqlite"
    settings = Settings(
        database_url=f"sqlite+aiosqlite:///{db_file.as_posix()}",
        database_url_sync=f"sqlite:///{db_file.as_posix()}",
        jwt_secret_key="e2e-pipeline-jwt-secret-key-32bytes",
        redis_url="redis://127.0.0.1:6399/0",
        kafka_retry_base_delay_ms=10,
    )
    db = DatabaseManager(settings)
    await db.ensure_tables_for_dev()
    async with db.session_factory() as session:
        await seed_initial_data(session, settings)

    gateway_state.settings = settings
    gateway_state.db = db

    bus = InMemoryTopicBus(settings)
    ws_redis = WsForwardingRedis(ws_manager)
    # Isolate WebSocket Pub/Sub listener from any live host Redis during the in-process E2E test
    isolated_redis = GridRedisClient(settings)
    ws_manager.redis_client = isolated_redis

    simulator = GridSimulatorEngine(SimulatorConfig(seed=42))
    ingestion = ingestion_mod.IngestionPipeline(settings)
    ingestion.producer = bus
    processor = processor_mod.TelemetryProcessorWorker(
        settings=settings, db=db, redis=ws_redis, producer=bus
    )
    outbox_pub = outbox_mod.OutboxPublisher(settings=settings, db=db, producer=bus)
    alert_svc = alert_mod.AlertLifecycleService(
        settings=settings, db=db, redis=ws_redis, producer=bus
    )

    with TestClient(gateway_app) as client:
        login_resp = client.post(
            "/api/v1/auth/login",
            json={
                "username": settings.demo_operator_username,
                "password": settings.demo_operator_password,
            },
        )
        assert login_resp.status_code == 200
        token = login_resp.json()["access_token"]
        headers = {"Authorization": f"Bearer {token}"}

        with client.websocket_connect(f"/ws/telemetry?token={token}") as ws:
            hello = ws.receive_json()
            assert hello["type"] == "system.connected"

            # 1. Normal telemetry batch (15 events) + malformed raw event -> DLQ
            normal_batch = simulator.generate_batch(override_scenario=SimulationScenario.NORMAL)
            for evt in normal_batch:
                await bus.publish(
                    settings.kafka_topic_raw, evt.model_dump(mode="json"), key=evt.substation_code
                )

            # 2. Abnormal thermal overload targeted at SUB-NORTH-01 (3 sensors)
            anomaly_batch = simulator.generate_batch(
                override_scenario=SimulationScenario.THERMAL_OVERLOAD,
                target_substation="SUB-NORTH-01",
            )
            for evt in anomaly_batch:
                await bus.publish(
                    settings.kafka_topic_raw, evt.model_dump(mode="json"), key=evt.substation_code
                )

            # Drain raw -> ingestion -> validated (plus 1 malformed payload -> DLQ)
            await ingestion.handle_raw_bytes(b"{corrupt", topic=settings.kafka_topic_raw)
            for key, payload in list(bus.topics[settings.kafka_topic_raw]):
                await ingestion.handle_raw_bytes(
                    json.dumps(payload).encode("utf-8"),
                    topic=settings.kafka_topic_raw,
                    key=key,
                )
            assert len(bus.topics[settings.kafka_topic_dlq]) == 1
            assert len(bus.topics[settings.kafka_topic_validated]) == 30

            # Drain validated -> processor (plus duplicate delivery of first event)
            first_key, first_val = bus.topics[settings.kafka_topic_validated][0]
            for key, payload in list(bus.topics[settings.kafka_topic_validated]):
                await processor.process_payload(
                    json.dumps(payload).encode("utf-8"),
                    topic=settings.kafka_topic_validated,
                    key=key,
                )
            await processor.process_payload(
                json.dumps(first_val).encode("utf-8"),
                topic=settings.kafka_topic_validated,
                key=first_key,
            )
            assert processor.deduplicated_count == 1

            # Drain transactional outbox -> Kafka processed & alerts topics
            drained = await outbox_pub.publish_pending_batch()
            assert drained >= 33

            # Drain grid.alerts -> Alert Service
            for key, payload in list(bus.topics[settings.kafka_topic_alerts]):
                await alert_svc.process_payload(
                    json.dumps(payload).encode("utf-8"),
                    topic=settings.kafka_topic_alerts,
                    key=key,
                )

            # Verify WebSocket received real telemetry.reading & alert.created events
            expected_frames = 30 + len(bus.topics[settings.kafka_topic_alerts])
            received_types: set[str] = set()
            for _ in range(expected_frames):
                frame = ws.receive_json()
                received_types.add(frame["type"])
            assert "telemetry.reading" in received_types
            assert "alert.created" in received_types

        # Verify persisted data via REST API Gateway
        overview = client.get("/api/v1/overview", headers=headers).json()
        assert overview["total_substations"] == 5
        assert overview["active_alerts"] >= 3

        alerts = client.get(
            "/api/v1/alerts", headers=headers, params={"substation_code": "SUB-NORTH-01"}
        ).json()
        assert len(alerts) >= 3
        assert alerts[0]["status"] == "OPEN"

        # Transition alert directly via Alert Service & verify API reflects transition
        from uuid import UUID

        await alert_svc.transition_alert(
            UUID(alerts[0]["id"]),
            alert_mod.AlertStatus.ACKNOWLEDGED,
            actor=settings.demo_operator_username,
            note="E2E verified",
        )
        updated_alerts = client.get(
            "/api/v1/alerts", headers=headers, params={"status": "ACKNOWLEDGED"}
        ).json()
        assert len(updated_alerts) == 1

    async with db.session_factory() as session:
        assert await session.scalar(select(func.count(TelemetryEvent.id))) == 30
        assert await session.scalar(select(func.count(TelemetryReading.id))) == 30
        assert await session.scalar(select(func.count(Alert.id))) >= 3
        pending_outbox = await session.scalar(
            select(func.count(OutboxEvent.id)).where(OutboxEvent.status != "PUBLISHED")
        )
        assert pending_outbox == 0

    await isolated_redis.close()
    await db.close()


LIVE_INFRA = os.getenv("RUN_LIVE_INFRA_TESTS") == "1"


@pytest.mark.e2e
@pytest.mark.skipif(
    not LIVE_INFRA,
    reason="Requires running full Docker Compose stack (set RUN_LIVE_INFRA_TESTS=1)",
)
async def test_full_pipeline_simulator_to_api_gateway() -> None:
    """Verify Simulator -> Kafka -> Ingestion -> Processor -> PG -> Alert -> Gateway."""
    base_url = os.getenv("API_GATEWAY_URL", "http://localhost:8000")
    username = os.getenv("DEMO_OPERATOR_USERNAME", "operator@gridpulse.local")
    password = os.getenv("DEMO_OPERATOR_PASSWORD", "ChangeMeOperator!2026")

    async with httpx.AsyncClient(base_url=base_url, timeout=10.0) as client:
        login_resp = await client.post(
            "/api/v1/auth/login", json={"username": username, "password": password}
        )
        assert login_resp.status_code == 200
        token = login_resp.json()["access_token"]
        headers = {"Authorization": f"Bearer {token}"}

        inj = await client.post(
            "/api/v1/simulation/inject",
            headers=headers,
            json={
                "scenario": "thermal_overload",
                "substation_code": "SUB-NORTH-01",
                "burst_count": 2,
            },
        )
        assert inj.status_code == 200

        found_alert = None
        for _ in range(15):
            await asyncio.sleep(1.0)
            alerts_resp = await client.get(
                "/api/v1/alerts",
                headers=headers,
                params={"substation_code": "SUB-NORTH-01"},
            )
            assert alerts_resp.status_code == 200
            if alerts_resp.json():
                found_alert = alerts_resp.json()[0]
                break

        assert found_alert is not None
        assert found_alert["substation_code"] == "SUB-NORTH-01"

        if found_alert["status"] == "OPEN":
            ack = await client.post(
                f"/api/v1/alerts/{found_alert['id']}/acknowledge",
                headers=headers,
                json={"note": "E2E automated test acknowledgement"},
            )
            assert ack.status_code == 200
            assert ack.json()["status"] == "ACKNOWLEDGED"
