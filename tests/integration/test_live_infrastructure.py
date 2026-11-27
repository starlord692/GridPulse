import os
import time
from uuid import uuid4

import pytest
from gridpulse_shared.config import get_settings
from gridpulse_shared.database import DatabaseManager
from gridpulse_shared.kafka_client import GridKafkaConsumer, GridKafkaProducer, deserialize_json
from gridpulse_shared.redis_client import GridRedisClient
from gridpulse_shared.schemas import TelemetryEventSchema, TelemetryMeasurements

LIVE_INFRA = os.getenv("RUN_LIVE_INFRA_TESTS") == "1"


@pytest.mark.integration
@pytest.mark.skipif(
    not LIVE_INFRA,
    reason="Requires live PostgreSQL, Redis, and Kafka KRaft (set RUN_LIVE_INFRA_TESTS=1)",
)
async def test_live_kafka_postgres_redis_connectivity() -> None:
    settings = get_settings()
    db = DatabaseManager(settings)
    redis = GridRedisClient(settings)
    producer = GridKafkaProducer(settings, client_suffix="int-test-prod")
    consumer = GridKafkaConsumer(
        settings,
        topics=[settings.kafka_topic_raw],
        group_id=f"gridpulse-int-{uuid4()}",
        client_suffix="int-test-cons",
    )

    try:
        db_ok, _, db_err = await db.check_health()
        assert db_ok, f"PostgreSQL unavailable: {db_err}"

        redis_ok, _, redis_err = await redis.check_health()
        assert redis_ok, f"Redis unavailable: {redis_err}"

        await producer.start()
        await consumer.start()

        evt = TelemetryEventSchema(
            substation_code="SUB-NORTH-01",
            sensor_code="SUB-NORTH-01-PMU-01",
            measurements=TelemetryMeasurements(
                voltage_kv=13.8,
                current_a=250.0,
                frequency_hz=60.0,
                active_power_mw=5.7,
                reactive_power_mvar=1.6,
                power_factor=0.96,
                temperature_c=52.0,
            ),
        )
        await producer.publish(
            topic=settings.kafka_topic_raw,
            payload=evt.model_dump(mode="json"),
            key=evt.substation_code,
        )

        matched = False
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            rec = await consumer.get_one(timeout_ms=500)
            if rec and rec.value:
                parsed = deserialize_json(rec.value)
                if parsed.get("event_id") == str(evt.event_id):
                    matched = True
                    await consumer.commit_record(rec)
                    break
        assert matched is True
    finally:
        await consumer.stop()
        await producer.stop()
        await redis.close()
        await db.close()
