import importlib.util
import sys
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from gridpulse_shared.config import Settings
from gridpulse_shared.database import DatabaseManager, seed_initial_data
from gridpulse_shared.models import Alert, AlertEvent, OutboxEvent, TelemetryEvent, TelemetryReading
from gridpulse_shared.schemas import (
    AlertCategory,
    AlertEventPayload,
    AlertStatus,
    SeverityLevel,
    TelemetryMeasurements,
    ValidatedTelemetryEvent,
)
from sqlalchemy import func, select
from sqlalchemy.exc import OperationalError


def _load_module(alias: str, file_path: Path) -> Any:
    spec = importlib.util.spec_from_file_location(alias, str(file_path))
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[alias] = mod
    spec.loader.exec_module(mod)
    return mod


ROOT = Path(__file__).resolve().parents[2]
processor_worker_mod = _load_module(
    "processor_worker_mod", ROOT / "backend" / "telemetry-processor" / "app" / "worker.py"
)
alert_service_mod = _load_module(
    "alert_service_mod", ROOT / "backend" / "alert-service" / "app" / "service.py"
)


class FakeRedis:
    def __init__(self) -> None:
        self.events: list[tuple[str, dict[str, Any]]] = []
        self.cache: dict[str, dict[str, Any]] = {}

    async def set_json(self, key: str, value: dict[str, Any], ttl_seconds: int = 300) -> bool:
        self.cache[key] = value
        return True

    async def publish_ws_event(self, event_type: str, data: dict[str, Any]) -> bool:
        self.events.append((event_type, data))
        return True


class FakeKafkaProducer:
    def __init__(self) -> None:
        self.messages: list[tuple[str, dict[str, Any], str | None]] = []
        self.dlq: list[dict[str, Any]] = []

    @property
    def is_connected(self) -> bool:
        return True

    async def publish(
        self, topic: str, payload: dict[str, Any], key: str | None = None, **_kwargs: Any
    ) -> None:
        self.messages.append((topic, payload, key))

    async def publish_dlq(self, **kwargs: Any) -> None:
        self.dlq.append(kwargs)


@pytest.fixture
async def isolated_db(tmp_path: Path) -> DatabaseManager:
    db_file = tmp_path / "gridpulse_unit.sqlite"
    settings = Settings(
        database_url=f"sqlite+aiosqlite:///{db_file.as_posix()}",
        database_url_sync=f"sqlite:///{db_file.as_posix()}",
        kafka_retry_base_delay_ms=10,
        kafka_max_retries=2,
    )
    db = DatabaseManager(settings)
    await db.ensure_tables_for_dev()
    async with db.session_factory() as session:
        await seed_initial_data(session, settings)
    yield db
    await db.close()


@pytest.mark.unit
async def test_duplicate_kafka_event_is_idempotent(isolated_db: DatabaseManager) -> None:
    settings = isolated_db.settings
    fake_redis = FakeRedis()
    fake_prod = FakeKafkaProducer()
    worker = processor_worker_mod.TelemetryProcessorWorker(
        settings=settings,
        db=isolated_db,
        redis=fake_redis,
        producer=fake_prod,
    )

    event_id = uuid4()
    evt = ValidatedTelemetryEvent(
        event_id=event_id,
        substation_code="SUB-NORTH-01",
        sensor_code="SUB-NORTH-01-PMU-01",
        measurements=TelemetryMeasurements(
            voltage_kv=11.9,  # Critical sag triggers alert
            current_a=310.0,
            frequency_hz=60.0,
            active_power_mw=6.0,
            reactive_power_mvar=1.5,
            power_factor=0.96,
            temperature_c=55.0,
        ),
    )
    raw = evt.model_dump_json().encode("utf-8")

    # Deliver same Kafka message twice (at-least-once redelivery simulation)
    assert await worker.process_payload(raw, topic="grid.telemetry.validated", offset=1) is True
    assert await worker.process_payload(raw, topic="grid.telemetry.validated", offset=1) is True

    assert worker.processed_count == 1
    assert worker.deduplicated_count == 1

    async with isolated_db.session_factory() as session:
        evt_count = await session.scalar(select(func.count(TelemetryEvent.id)))
        rd_count = await session.scalar(select(func.count(TelemetryReading.id)))
        outbox_alerts = await session.scalar(
            select(func.count(OutboxEvent.id)).where(
                OutboxEvent.topic == settings.kafka_topic_alerts
            )
        )
        outbox_processed = await session.scalar(
            select(func.count(OutboxEvent.id)).where(
                OutboxEvent.topic == settings.kafka_topic_processed
            )
        )
        assert evt_count == 1
        assert rd_count == 1
        assert outbox_alerts == 1
        assert outbox_processed == 1


@pytest.mark.unit
async def test_transient_db_failure_retries_and_exhaustion_routes_to_dlq(
    isolated_db: DatabaseManager,
) -> None:
    settings = isolated_db.settings
    fake_redis = FakeRedis()
    fake_prod = FakeKafkaProducer()
    worker = processor_worker_mod.TelemetryProcessorWorker(
        settings=settings,
        db=isolated_db,
        redis=fake_redis,
        producer=fake_prod,
    )

    # First test transient error recovering on attempt 2
    call_count = 0
    original_persist = worker._persist_idempotently

    async def flaky_persist(*args: Any, **kwargs: Any) -> bool:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            raise OperationalError("SELECT 1", {}, Exception("temporary db blip"))
        return await original_persist(*args, **kwargs)

    worker._persist_idempotently = flaky_persist  # type: ignore[method-assign]

    evt = ValidatedTelemetryEvent(
        substation_code="SUB-EAST-02",
        sensor_code="SUB-EAST-02-PMU-01",
        measurements=TelemetryMeasurements(
            voltage_kv=13.8,
            current_a=200.0,
            frequency_hz=60.0,
            active_power_mw=4.5,
            reactive_power_mvar=1.1,
            power_factor=0.96,
            temperature_c=52.0,
        ),
    )
    assert (
        await worker.process_payload(
            evt.model_dump_json().encode("utf-8"), topic="grid.telemetry.validated"
        )
        is True
    )
    assert worker.processed_count == 1
    assert worker.dlq_count == 0

    # Now simulate permanent DB outage exhausting retries -> routes to DLQ
    async def always_down(*_args: Any, **_kwargs: Any) -> bool:
        raise OperationalError("SELECT 1", {}, Exception("postgresql unavailable"))

    worker._persist_idempotently = always_down  # type: ignore[method-assign]
    evt2 = evt.model_copy(update={"event_id": uuid4()})
    assert (
        await worker.process_payload(
            evt2.model_dump_json().encode("utf-8"), topic="grid.telemetry.validated"
        )
        is True
    )
    assert worker.dlq_count == 1
    assert len(fake_prod.dlq) == 1
    assert fake_prod.dlq[0]["error_type"] == "OperationalError"


@pytest.mark.unit
async def test_alert_deduplication_and_validated_state_transitions(
    isolated_db: DatabaseManager,
) -> None:
    settings = isolated_db.settings
    fake_redis = FakeRedis()
    fake_prod = FakeKafkaProducer()
    svc = alert_service_mod.AlertLifecycleService(
        settings=settings,
        db=isolated_db,
        redis=fake_redis,
        producer=fake_prod,
    )

    event_id = uuid4()
    payload = AlertEventPayload(
        event_id=event_id,
        correlation_id="corr-1",
        dedup_key=f"{event_id}:THERMAL_OVERLOAD",
        substation_code="SUB-NORTH-01",
        sensor_code="SUB-NORTH-01-PMU-01",
        severity=SeverityLevel.CRITICAL,
        category=AlertCategory.THERMAL_OVERLOAD,
        title="Thermal Overload on SUB-NORTH-01",
        description="Transformer core reached 94.2 C",
        metric_name="temperature_c",
        observed_value=94.2,
        threshold_value=90.0,
    )
    raw = payload.model_dump_json().encode("utf-8")

    # Deliver duplicate alert messages
    await svc.process_payload(raw, topic="grid.alerts")
    await svc.process_payload(raw, topic="grid.alerts")

    assert svc.created_count == 1
    assert svc.deduplicated_count == 1

    async with isolated_db.session_factory() as session:
        alerts = (await session.scalars(select(Alert))).all()
        assert len(alerts) == 1
        alert_id = alerts[0].id

    # Valid transition: OPEN -> ACKNOWLEDGED
    ack = await svc.transition_alert(
        alert_id,
        AlertStatus.ACKNOWLEDGED,
        actor="operator@gridpulse.local",
        note="Inspecting cooling fans",
    )
    assert ack.status == "ACKNOWLEDGED"

    # Invalid transition: ACKNOWLEDGED -> ACKNOWLEDGED
    with pytest.raises(alert_service_mod.InvalidAlertTransitionError):
        await svc.transition_alert(
            alert_id, AlertStatus.ACKNOWLEDGED, actor="operator@gridpulse.local"
        )

    # Valid transition: ACKNOWLEDGED -> RESOLVED
    res = await svc.transition_alert(
        alert_id, AlertStatus.RESOLVED, actor="operator@gridpulse.local", note="Load rebalanced"
    )
    assert res.status == "RESOLVED"

    # Invalid transition: RESOLVED -> ACKNOWLEDGED
    with pytest.raises(alert_service_mod.InvalidAlertTransitionError):
        await svc.transition_alert(
            alert_id, AlertStatus.ACKNOWLEDGED, actor="operator@gridpulse.local"
        )

    async with isolated_db.session_factory() as session:
        history = (
            await session.scalars(
                select(AlertEvent)
                .where(AlertEvent.alert_id == alert_id)
                .order_by(AlertEvent.occurred_at)
            )
        ).all()
        assert [h.new_status for h in history] == ["OPEN", "ACKNOWLEDGED", "RESOLVED"]
