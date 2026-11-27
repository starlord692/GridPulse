"""Async-friendly MQTT publisher for the GridPulse Sensor Simulator."""

import asyncio
import json
import threading
from typing import Any

import paho.mqtt.client as mqtt
from gridpulse_shared.config import Settings
from gridpulse_shared.logging import get_logger
from gridpulse_shared.schemas import TelemetryEventSchema

logger = get_logger(__name__)


class GridMqttPublisher:
    """Publishes simulated substation telemetry to Eclipse Mosquitto with QoS 1."""

    def __init__(self, settings: Settings, client_id: str = "gridpulse-simulator-mqtt") -> None:
        self.settings = settings
        self.client_id = client_id
        self._connected = threading.Event()
        self._started = False
        self.last_error: str | None = None
        self._client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=client_id,
            protocol=mqtt.MQTTv311,
        )
        if settings.mqtt_username:
            self._client.username_pw_set(settings.mqtt_username, settings.mqtt_password)
        self._client.reconnect_delay_set(min_delay=1, max_delay=10)
        self._client.on_connect = self._on_connect
        self._client.on_disconnect = self._on_disconnect

    def _on_connect(
        self,
        _client: mqtt.Client,
        _userdata: Any,
        _flags: mqtt.ConnectFlags,
        reason_code: mqtt.ReasonCode,
        _properties: mqtt.Properties | None = None,
    ) -> None:
        if reason_code == 0 or not getattr(reason_code, "is_failure", False):
            self._connected.set()
            self.last_error = None
            logger.info(
                "Simulator connected to MQTT broker %s:%s",
                self.settings.mqtt_broker_host,
                self.settings.mqtt_broker_port,
            )
        else:
            self._connected.clear()
            self.last_error = f"MQTT connect rejected: {reason_code}"

    def _on_disconnect(
        self,
        _client: mqtt.Client,
        _userdata: Any,
        _flags: mqtt.DisconnectFlags,
        reason_code: mqtt.ReasonCode,
        _properties: mqtt.Properties | None = None,
    ) -> None:
        self._connected.clear()
        if reason_code != 0:
            self.last_error = f"MQTT disconnected: {reason_code}"
            logger.warning("Simulator MQTT disconnected: %s", reason_code)

    @property
    def is_connected(self) -> bool:
        return self._started and self._connected.is_set()

    async def start(self) -> None:
        if self._started:
            return
        self._client.connect(
            self.settings.mqtt_broker_host,
            self.settings.mqtt_broker_port,
            keepalive=20,
        )
        self._client.loop_start()
        self._started = True
        for _ in range(25):
            if self._connected.is_set():
                return
            await asyncio.sleep(0.2)
        if not self._connected.is_set():
            raise ConnectionError(self.last_error or "Timed out waiting for MQTT broker CONNACK")

    async def publish_event(self, event: TelemetryEventSchema) -> str:
        if not self.is_connected:
            raise ConnectionError("MQTT publisher is not connected")
        topic = (
            f"gridpulse/substations/{event.substation_code}"
            f"/sensors/{event.sensor_code}/telemetry"
        )
        payload = json.dumps(event.model_dump(mode="json"), default=str)
        info = self._client.publish(topic, payload=payload, qos=self.settings.mqtt_qos)
        await asyncio.to_thread(info.wait_for_publish, 5.0)
        return topic

    async def stop(self) -> None:
        if self._started:
            try:
                self._client.loop_stop()
                self._client.disconnect()
            finally:
                self._started = False
                self._connected.clear()
                logger.info("Simulator MQTT publisher stopped")
