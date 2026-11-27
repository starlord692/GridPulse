import importlib.util
import random
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from gridpulse_shared.config import Settings
from gridpulse_shared.database import DatabaseManager, seed_initial_data
from gridpulse_shared.models import OutboxEvent, TelemetryEvent, TelemetryReading
from gridpulse_shared.schemas import TelemetryMeasurements, ValidatedTelemetryEvent
from sqlalchemy import func, select


def _load_mod(alias: str, path: Path) -> Any:
    spec = importlib.util.spec_from_file_location(alias, str(path))
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[alias] = mod
    spec.loader.exec_module(mod)
    return mod


ROOT = Path(__file__).resolve().parents[2]
worker_mod = _load_mod(
    "outbox_test_worker_mod", ROOT / "backend" / "telemetry-processor" / "app" / "worker.py"
)
outbox_mod = _load_mod(
    "outbox_test_pub_mod", ROOT / "backend" / "telemetry-processor" / "app" / "outbox.py"
)


class FakeRedis:
    async def set_json(self, _k: str, _v: dict[str, Any], ttl_seconds: int = 120) -> bool:
        return True

    async def publish_ws_event(self, _t: str, _d: dict[str, Any]) -> bool:
        return True


class FlakyKafkaProducer:
    def __init__(self) -> None:
        self.published: list[tuple[str, dict[str, Any], str | None]] = []
        self.dlq: list[dict[str, Any]] = []
        self.fail_publish = False

    @property
    def is_connected(self) -> bool:
        return True

    async def publish(
        self, topic: str, payload: dict[str, Any], key: str | None = None, **_kwargs: Any
    ) -> None:
        if self.fail_publish:
            raise TimeoutError("Simulated Kafka broker outage")
        self.published.append((topic, payload, key))

    async def publish_dlq(self, **kwargs: Any) -> None:
        self.dlq.append(kwargs)


@pytest.fixture
async def outbox_db(tmp_path: Path) -> DatabaseManager:
    db_file = tmp_path / "outbox_test.sqlite"
    settings = Settings(
        database_url=f"sqlite+aiosqlite:///{db_file.as_posix()}",
        database_url_sync=f"sqlite:///{db_file.as_posix()}",
        kafka_retry_base_delay_ms=10,
        outbox_max_retries=2,
        outbox_lease_seconds=10,
    )
    db = DatabaseManager(settings)
    await db.ensure_tables_for_dev()
    async with db.session_factory() as session:
        await seed_initial_data(session, settings)
    yield db
    await db.close()


@pytest.mark.unit
async def test_crash_after_db_commit_recovers_via_outbox_without_duplicates(
    outbox_db: DatabaseManager,
) -> None:
    """Simulates a crash/Kafka outage after PostgreSQL commit but before Kafka publication."""
    settings = outbox_db.settings
    producer = FlakyKafkaProducer()
    producer.fail_publish = True  # Kafka unreachable at commit time

    worker = worker_mod.TelemetryProcessorWorker(
        settings=settings,
        db=outbox_db,
        redis=FakeRedis(),
        producer=producer,
    )
    pub_instance_1 = outbox_mod.OutboxPublisher(
        settings=settings,
        db=outbox_db,
        producer=producer,
        publisher_id="pod-1",
        rng=random.Random(1),
    )

    event_id = uuid4()
    evt = ValidatedTelemetryEvent(
        event_id=event_id,
        substation_code="SUB-NORTH-01",
        sensor_code="SUB-NORTH-01-PMU-01",
        measurements=TelemetryMeasurements(
            voltage_kv=13.8,
            current_a=310.0,
            frequency_hz=60.0,
            active_power_mw=7.1,
            reactive_power_mvar=2.0,
            power_factor=0.96,
            temperature_c=93.5,  # Critical thermal anomaly -> produces processed + alert outbox
        ),
    )
    raw = evt.model_dump_json().encode("utf-8")

    # 1. Worker commits telemetry_event, reading, and 2 outbox_events atomically
    assert await worker.process_payload(raw, topic="grid.telemetry.validated") is True

    # 2. First publish attempt fails due to Kafka outage -> rows stay PENDING with retry_count=1
    published_first = await pub_instance_1.publish_pending_batch()
    assert published_first == 0
    assert len(producer.published) == 0

    # 3. Simulate consumer restart redelivering the SAME event AND stale PROCESSING lock takeover
    assert await worker.process_payload(raw, topic="grid.telemetry.validated") is True
    assert worker.deduplicated_count == 1

    async with outbox_db.session_factory() as session:
        rows = (await session.scalars(select(OutboxEvent))).all()
        assert len(rows) == 2
        # Simulate one row left PROCESSING by a crashed pod whose lease expired
        rows[0].status = "PROCESSING"
        rows[0].locked_by = "crashed-pod"
        rows[0].locked_at = datetime.now(UTC) - timedelta(seconds=60)
        rows[1].next_attempt_at = datetime.now(UTC) - timedelta(seconds=1)
        await session.commit()

    # 4. Kafka recovers and new OutboxPublisher instance drains both events
    producer.fail_publish = False
    pub_instance_2 = outbox_mod.OutboxPublisher(
        settings=settings,
        db=outbox_db,
        producer=producer,
        publisher_id="pod-2",
        rng=random.Random(2),
    )
    published_recovered = await pub_instance_2.publish_pending_batch()
    assert published_recovered == 2

    topics = {t for t, _p, _k in producer.published}
    assert topics == {settings.kafka_topic_processed, settings.kafka_topic_alerts}

    # Verify zero duplicate business records in DB and all outbox rows marked PUBLISHED
    async with outbox_db.session_factory() as session:
        assert await session.scalar(select(func.count(TelemetryEvent.id))) == 1
        assert await session.scalar(select(func.count(TelemetryReading.id))) == 1
        statuses = (await session.scalars(select(OutboxEvent.status))).all()
        assert statuses == ["PUBLISHED", "PUBLISHED"]


@pytest.mark.unit
async def test_outbox_exhausted_retries_routes_to_dlq(outbox_db: DatabaseManager) -> None:
    settings = outbox_db.settings
    producer = FlakyKafkaProducer()
    producer.fail_publish = True

    worker = worker_mod.TelemetryProcessorWorker(
        settings=settings, db=outbox_db, redis=FakeRedis(), producer=producer
    )
    publisher = outbox_mod.OutboxPublisher(
        settings=settings, db=outbox_db, producer=producer, rng=random.Random(3)
    )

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
    await worker.process_payload(
        evt.model_dump_json().encode("utf-8"), topic="grid.telemetry.validated"
    )

    # Attempt 1 -> retry_count=1, PENDING
    await publisher.publish_pending_batch()
    async with outbox_db.session_factory() as session:
        row = await session.scalar(select(OutboxEvent))
        assert row is not None
        row.next_attempt_at = datetime.now(UTC) - timedelta(seconds=1)
        await session.commit()

    # Attempt 2 -> retry_count=2 == max_retries -> DEAD_LETTERED + DLQ published
    await publisher.publish_pending_batch()
    async with outbox_db.session_factory() as session:
        row = await session.scalar(select(OutboxEvent))
        assert row is not None
        assert row.status == "DEAD_LETTERED"
    assert len(producer.dlq) == 1
