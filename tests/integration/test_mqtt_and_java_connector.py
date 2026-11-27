import asyncio
import json
import os
from uuid import uuid4

import httpx
import paho.mqtt.client as mqtt
import pytest
from gridpulse_shared.config import get_settings
from gridpulse_shared.models import Alert, TelemetryEvent, TelemetryReading
from gridpulse_shared.schemas import TelemetryEventSchema, TelemetryMeasurements
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import create_async_engine

LIVE_INFRA = os.getenv("RUN_LIVE_INFRA_TESTS") == "1"


def _mqtt_publish_once(
    host: str,
    port: int,
    username: str,
    password: str,
    topic: str,
    payload: str,
) -> None:
    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"gridpulse-it-{uuid4().hex[:8]}",
        protocol=mqtt.MQTTv311,
    )
    client.username_pw_set(username, password)
    client.connect(host, port, keepalive=15)
    client.loop_start()
    try:
        info = client.publish(topic, payload=payload, qos=1)
        info.wait_for_publish(timeout=5.0)
    finally:
        client.loop_stop()
        client.disconnect()


@pytest.mark.integration
@pytest.mark.skipif(
    not LIVE_INFRA,
    reason="Requires live Mosquitto, Java Connector, Kafka, and PG (set RUN_LIVE_INFRA_TESTS=1)",
)
async def test_mqtt_to_java_connector_to_kafka_to_postgres_and_alerts() -> None:
    """Prove MQTT -> Java Connector -> Kafka -> Ingestion -> Processor -> PG -> Alert -> API."""
    settings = get_settings()
    connector_url = os.getenv("GRID_CONNECTOR_URL", "http://localhost:8004")
    gw_url = os.getenv("API_GATEWAY_URL", "http://localhost:18000")
    mqtt_host = os.getenv("MQTT_BROKER_HOST", "localhost")
    mqtt_port = int(os.getenv("MQTT_BROKER_PORT", "1883"))
    mqtt_user = os.getenv("MQTT_USERNAME", settings.mqtt_username)
    mqtt_pass = os.getenv("MQTT_PASSWORD", settings.mqtt_password)

    async with httpx.AsyncClient(timeout=10.0) as client:
        ready_resp = await client.get(f"{connector_url}/ready")
        assert ready_resp.status_code == 200
        before_status = (await client.get(f"{connector_url}/status")).json()

        # 1. Publish invalid MQTT payload -> Java connector must reject without crashing
        bad_topic = "gridpulse/substations/SUB-EAST-02/sensors/SUB-EAST-02-PMU-01/telemetry"
        await asyncio.to_thread(
            _mqtt_publish_once,
            mqtt_host,
            mqtt_port,
            mqtt_user,
            mqtt_pass,
            bad_topic,
            '{"simulated": false, "bad": true}',
        )

        # 2. Publish valid critical thermal event over MQTT
        event_id = uuid4()
        evt = TelemetryEventSchema(
            event_id=event_id,
            correlation_id=f"mqtt-e2e-{event_id.hex[:8]}",
            substation_code="SUB-EAST-02",
            sensor_code="SUB-EAST-02-PMU-01",
            measurements=TelemetryMeasurements(
                voltage_kv=13.81,
                current_a=310.0,
                frequency_hz=60.01,
                active_power_mw=7.1,
                reactive_power_mvar=2.0,
                power_factor=0.96,
                temperature_c=95.5,
            ),
        )
        topic = f"gridpulse/substations/{evt.substation_code}/sensors/{evt.sensor_code}/telemetry"
        payload_json = json.dumps(evt.model_dump(mode="json"), default=str)

        await asyncio.to_thread(
            _mqtt_publish_once, mqtt_host, mqtt_port, mqtt_user, mqtt_pass, topic, payload_json
        )
        # 3. Publish exact duplicate event_id over MQTT to test downstream idempotency
        await asyncio.to_thread(
            _mqtt_publish_once, mqtt_host, mqtt_port, mqtt_user, mqtt_pass, topic, payload_json
        )

        # Poll PostgreSQL until Java connector -> Kafka -> Processor -> Alert completes
        engine = create_async_engine(settings.database_url)
        try:
            persisted_event = None
            persisted_alert = None
            for _ in range(30):
                await asyncio.sleep(0.5)
                async with engine.connect() as conn:
                    ev_cnt = await conn.scalar(
                        select(func.count(TelemetryEvent.id)).where(
                            TelemetryEvent.event_id == event_id
                        )
                    )
                    al_cnt = await conn.scalar(
                        select(func.count(Alert.id)).where(Alert.event_id == event_id)
                    )
                    if ev_cnt == 1 and al_cnt and al_cnt >= 1:
                        persisted_event = await conn.execute(
                            select(TelemetryEvent.source_service).where(
                                TelemetryEvent.event_id == event_id
                            )
                        )
                        rd_cnt = await conn.scalar(
                            select(func.count(TelemetryReading.id))
                            .join(
                                TelemetryEvent,
                                TelemetryReading.telemetry_event_id == TelemetryEvent.id,
                            )
                            .where(TelemetryEvent.event_id == event_id)
                        )
                        assert rd_cnt == 1
                        persisted_alert = al_cnt
                        break

            assert persisted_event is not None, "MQTT event was not persisted to PostgreSQL"
            assert persisted_event.scalar_one() == "grid-connector-service"
            assert persisted_alert == 1
        finally:
            await engine.dispose()

        after_status = (await client.get(f"{connector_url}/status")).json()
        assert after_status["invalid_messages"] > before_status["invalid_messages"]
        assert after_status["kafka_published"] >= before_status["kafka_published"] + 2

        # Verify API Gateway exposes the persisted alert
        login_resp = await client.post(
            f"{gw_url}/api/v1/auth/login",
            json={
                "username": settings.demo_operator_username,
                "password": settings.demo_operator_password,
            },
        )
        assert login_resp.status_code == 200
        token = login_resp.json()["access_token"]
        alerts_resp = await client.get(
            f"{gw_url}/api/v1/alerts",
            headers={"Authorization": f"Bearer {token}"},
            params={"substation_code": "SUB-EAST-02", "limit": 50},
        )
        assert alerts_resp.status_code == 200
        assert any(a["event_id"] == str(event_id) for a in alerts_resp.json())
