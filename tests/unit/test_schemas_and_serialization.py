import json
from uuid import uuid4

import pytest
from gridpulse_shared.kafka_client import deserialize_json, serialize_json
from gridpulse_shared.schemas import (
    DLQEnvelope,
    SimulationScenario,
    TelemetryEventSchema,
    TelemetryMeasurements,
)
from pydantic import ValidationError


@pytest.mark.unit
def test_valid_telemetry_event_roundtrip() -> None:
    event = TelemetryEventSchema(
        substation_code="SUB-NORTH-01",
        sensor_code="SUB-NORTH-01-PMU-01",
        scenario=SimulationScenario.NORMAL,
        measurements=TelemetryMeasurements(
            voltage_kv=13.81,
            current_a=240.5,
            frequency_hz=60.01,
            active_power_mw=5.5,
            reactive_power_mvar=1.8,
            power_factor=0.95,
            temperature_c=52.4,
        ),
    )
    raw = serialize_json(event.model_dump(mode="json"))
    decoded = deserialize_json(raw)
    rehydrated = TelemetryEventSchema.model_validate(decoded)
    assert rehydrated.event_id == event.event_id
    assert rehydrated.substation_code == "SUB-NORTH-01"
    assert rehydrated.simulated is True


@pytest.mark.unit
def test_non_simulated_telemetry_rejected() -> None:
    with pytest.raises(ValidationError):
        TelemetryEventSchema(
            simulated=False,
            substation_code="SUB-NORTH-01",
            sensor_code="SUB-NORTH-01-PMU-01",
            measurements=TelemetryMeasurements(
                voltage_kv=13.8,
                current_a=200.0,
                frequency_hz=60.0,
                active_power_mw=4.5,
                reactive_power_mvar=1.1,
                power_factor=0.97,
                temperature_c=50.0,
            ),
        )


@pytest.mark.unit
def test_measurement_bounds_validation() -> None:
    with pytest.raises(ValidationError):
        TelemetryMeasurements(
            voltage_kv=13.8,
            current_a=200.0,
            frequency_hz=60.0,
            active_power_mw=4.5,
            reactive_power_mvar=1.1,
            power_factor=1.25,  # Invalid > 1.0
            temperature_c=50.0,
        )


@pytest.mark.unit
def test_dlq_envelope_preserves_original_payload() -> None:
    env = DLQEnvelope(
        source_service="telemetry-ingestion",
        source_topic="grid.telemetry.raw",
        partition=2,
        offset=109,
        message_key="SUB-EAST-02",
        error_type="ValidationError",
        error_message="Missing measurements",
        retry_count=0,
        original_payload={"broken": True, "event_id": str(uuid4())},
    )
    encoded = json.dumps(env.model_dump(mode="json"))
    assert "SUB-EAST-02" in encoded
    assert "ValidationError" in encoded
