import importlib.util
import sys
from pathlib import Path
from typing import Any

import pytest
from gridpulse_shared.config import Settings
from gridpulse_shared.schemas import TelemetryEventSchema, TelemetryMeasurements

INGESTION_PROCESSOR_PATH = (
    Path(__file__).resolve().parents[2] / "backend" / "telemetry-ingestion" / "app" / "processor.py"
)
_spec = importlib.util.spec_from_file_location(
    "ingestion_processor_mod", str(INGESTION_PROCESSOR_PATH)
)
assert _spec is not None and _spec.loader is not None
_mod = importlib.util.module_from_spec(_spec)
sys.modules["ingestion_processor_mod"] = _mod
_spec.loader.exec_module(_mod)
IngestionPipeline = _mod.IngestionPipeline


class FakeKafkaProducer:
    def __init__(self) -> None:
        self.published: list[tuple[str, dict[str, Any], str | None]] = []
        self.dlq_calls: list[dict[str, Any]] = []
        self.fail_publish = False

    @property
    def is_connected(self) -> bool:
        return True

    async def publish(
        self, topic: str, payload: dict[str, Any], key: str | None = None, **_kwargs: Any
    ) -> None:
        if self.fail_publish:
            raise TimeoutError("Kafka broker timeout")
        self.published.append((topic, payload, key))

    async def publish_dlq(self, **kwargs: Any) -> None:
        self.dlq_calls.append(kwargs)


@pytest.mark.unit
async def test_ingestion_routes_malformed_json_to_dlq() -> None:
    settings = Settings(kafka_retry_base_delay_ms=10)
    pipeline = IngestionPipeline(settings)
    fake_prod = FakeKafkaProducer()
    pipeline.producer = fake_prod  # type: ignore[assignment]

    handled = await pipeline.handle_raw_bytes(
        b"{not-valid-json",
        topic="grid.telemetry.raw",
        partition=0,
        offset=10,
        key="SUB-NORTH-01",
    )
    assert handled is True
    assert pipeline.dlq_count == 1
    assert len(fake_prod.dlq_calls) == 1
    assert fake_prod.dlq_calls[0]["error_type"] == "JSONDecodeError"


@pytest.mark.unit
async def test_ingestion_routes_schema_violation_to_dlq() -> None:
    settings = Settings(kafka_retry_base_delay_ms=10)
    pipeline = IngestionPipeline(settings)
    fake_prod = FakeKafkaProducer()
    pipeline.producer = fake_prod  # type: ignore[assignment]

    bad_payload = b'{"substation_code": "SUB-NORTH-01", "simulated": true}'
    handled = await pipeline.handle_raw_bytes(bad_payload, topic="grid.telemetry.raw")
    assert handled is True
    assert pipeline.dlq_count == 1
    assert fake_prod.dlq_calls[0]["error_type"] == "ValidationError"


@pytest.mark.unit
async def test_ingestion_valid_event_forwarded_with_substation_key() -> None:
    settings = Settings(kafka_retry_base_delay_ms=10)
    pipeline = IngestionPipeline(settings)
    fake_prod = FakeKafkaProducer()
    pipeline.producer = fake_prod  # type: ignore[assignment]

    evt = TelemetryEventSchema(
        substation_code="SUB-EAST-02",
        sensor_code="SUB-EAST-02-PMU-01",
        measurements=TelemetryMeasurements(
            voltage_kv=13.8,
            current_a=220.0,
            frequency_hz=60.0,
            active_power_mw=5.0,
            reactive_power_mvar=1.4,
            power_factor=0.96,
            temperature_c=51.0,
        ),
    )
    handled = await pipeline.handle_raw_bytes(
        evt.model_dump_json().encode("utf-8"),
        topic="grid.telemetry.raw",
        key="SUB-EAST-02",
    )
    assert handled is True
    assert pipeline.processed_count == 1
    assert len(fake_prod.published) == 1
    topic, payload, key = fake_prod.published[0]
    assert topic == settings.kafka_topic_validated
    assert key == "SUB-EAST-02"
    assert payload["ingestion_node"] == "telemetry-ingestion"
