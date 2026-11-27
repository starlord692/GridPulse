import pytest
from gridpulse_shared.config import Settings
from gridpulse_shared.schemas import TelemetryEventSchema, TelemetryMeasurements

from gridpulse_simulator.mqtt_client import GridMqttPublisher


@pytest.mark.unit
async def test_mqtt_publisher_topic_convention_and_qos(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = Settings(
        mqtt_broker_host="mosquitto",
        mqtt_broker_port=1883,
        mqtt_username="gridpulse_mqtt",
        mqtt_password="change_me_mqtt_local",
        mqtt_qos=1,
    )
    pub = GridMqttPublisher(settings)
    published_calls: list[tuple[str, str, int]] = []

    class FakePublishInfo:
        def wait_for_publish(self, timeout: float = 5.0) -> None:
            return None

    def fake_publish(topic: str, payload: str, qos: int = 0) -> FakePublishInfo:
        published_calls.append((topic, payload, qos))
        return FakePublishInfo()

    pub._started = True
    pub._connected.set()
    monkeypatch.setattr(pub._client, "publish", fake_publish)

    evt = TelemetryEventSchema(
        substation_code="SUB-WEST-03",
        sensor_code="SUB-WEST-03-PMU-02",
        measurements=TelemetryMeasurements(
            voltage_kv=13.8,
            current_a=210.0,
            frequency_hz=60.0,
            active_power_mw=4.8,
            reactive_power_mvar=1.3,
            power_factor=0.96,
            temperature_c=52.0,
        ),
    )
    topic = await pub.publish_event(evt)
    assert topic == "gridpulse/substations/SUB-WEST-03/sensors/SUB-WEST-03-PMU-02/telemetry"
    assert len(published_calls) == 1
    assert published_calls[0][2] == 1
