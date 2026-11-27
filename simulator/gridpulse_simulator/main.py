"""FastAPI control plane and MQTT/Kafka telemetry emission loop for GridPulse Simulator."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from datetime import UTC, datetime
from typing import Any

from fastapi import FastAPI, HTTPException, Response, status
from gridpulse_shared.config import get_settings
from gridpulse_shared.kafka_client import GridKafkaProducer
from gridpulse_shared.logging import configure_logging, get_logger
from gridpulse_shared.metrics import metrics_response
from gridpulse_shared.redis_client import GridRedisClient
from gridpulse_shared.reliability import ShutdownCoordinator
from gridpulse_shared.schemas import DependencyStatus, HealthResponse, SimulationScenario
from prometheus_client import Counter, Gauge
from pydantic import BaseModel, Field

from gridpulse_simulator.engine import GridSimulatorEngine, SimulatorConfig
from gridpulse_simulator.mqtt_client import GridMqttPublisher

settings = get_settings()
configure_logging("grid-sensor-simulator", settings.log_level, settings.log_format)
logger = get_logger(__name__)

simulator_events_emitted_total = Counter(
    "simulator_events_emitted_total",
    "Total simulated telemetry events published",
    ["scenario"],
)
simulator_running_gauge = Gauge(
    "simulator_running_state",
    "Whether simulator loop is currently running (1 = running, 0 = stopped)",
)


class SimulationControlRequest(BaseModel):
    scenario: SimulationScenario | None = None
    interval_seconds: float | None = Field(default=None, ge=0.2, le=60.0)
    seed: int | None = None
    target_substation: str | None = None


class InjectAnomalyRequest(BaseModel):
    scenario: SimulationScenario = SimulationScenario.VOLTAGE_SAG
    substation_code: str | None = "SUB-NORTH-01"
    burst_count: int = Field(default=1, ge=1, le=10)


class SimulatorRuntime:
    def __init__(self) -> None:
        self.engine = GridSimulatorEngine(
            SimulatorConfig(
                scenario=SimulationScenario(settings.simulator_default_scenario),
                interval_seconds=settings.simulator_interval_seconds,
                seed=settings.simulator_random_seed,
                nominal_voltage_kv=settings.grid_nominal_voltage_kv,
                nominal_frequency_hz=settings.grid_nominal_frequency_hz,
            )
        )
        self.transport_mode = settings.simulator_transport_mode.lower()
        self.producer = GridKafkaProducer(settings, client_suffix="simulator")
        self.mqtt_publisher = GridMqttPublisher(settings)
        self.redis = GridRedisClient(settings)
        self.shutdown = ShutdownCoordinator()
        self.running: bool = settings.simulator_auto_start
        self.events_emitted: int = 0
        self.last_error: str | None = None
        self.last_emitted_at: datetime | None = None
        self._task: asyncio.Task[None] | None = None

    @property
    def uses_mqtt(self) -> bool:
        return self.transport_mode in ("mqtt", "both")

    @property
    def uses_kafka(self) -> bool:
        return self.transport_mode in ("kafka", "both")

    @property
    def transport_ready(self) -> bool:
        mqtt_ok = (not self.uses_mqtt) or self.mqtt_publisher.is_connected
        kafka_ok = (not self.uses_kafka) or self.producer.is_connected
        return mqtt_ok and kafka_ok

    async def start(self) -> None:
        await self._connect_transports_with_retry()
        self._task = asyncio.create_task(self._run_loop(), name="simulator-emit-loop")

    async def _connect_transports_with_retry(self) -> None:
        while not self.shutdown.is_shutting_down:
            try:
                if self.uses_mqtt and not self.mqtt_publisher.is_connected:
                    await self.mqtt_publisher.start()
                if self.uses_kafka and not self.producer.is_connected:
                    await self.producer.start()
                self.last_error = None
                return
            except Exception as exc:
                self.last_error = f"Transport connect failed ({self.transport_mode}): {exc}"
                logger.warning(
                    "Simulator waiting for %s availability: %s", self.transport_mode, exc
                )
                await asyncio.sleep(2.0)

    async def emit_once(
        self,
        override_scenario: SimulationScenario | None = None,
        target_substation: str | None = None,
    ) -> int:
        if not self.transport_ready:
            await self._connect_transports_with_retry()
        events = self.engine.generate_batch(
            override_scenario=override_scenario,
            target_substation=target_substation,
        )
        published = 0
        for event in events:
            if self.uses_mqtt:
                await self.mqtt_publisher.publish_event(event)
            if self.uses_kafka:
                await self.producer.publish(
                    topic=settings.kafka_topic_raw,
                    payload=event.model_dump(mode="json"),
                    key=event.substation_code,
                )
            published += 1
            simulator_events_emitted_total.labels(scenario=event.scenario.value).inc()
        self.events_emitted += published
        self.last_emitted_at = datetime.now(UTC)
        self.last_error = None
        await self.redis.set_json(
            "gridpulse:simulator:status",
            self.get_status_dict(),
            ttl_seconds=30,
        )
        return published

    async def _run_loop(self) -> None:
        simulator_running_gauge.set(1 if self.running else 0)
        while not self.shutdown.is_shutting_down:
            simulator_running_gauge.set(1 if self.running else 0)
            if self.running:
                try:
                    await self.emit_once()
                except Exception as exc:
                    self.last_error = str(exc)
                    logger.error("Simulator emission cycle failed: %s", exc)
                    await asyncio.sleep(2.0)
                    continue
            await asyncio.sleep(self.engine.config.interval_seconds)

    def get_status_dict(self) -> dict[str, Any]:
        return {
            "running": self.running,
            "transport_mode": self.transport_mode,
            "scenario": self.engine.config.scenario.value,
            "interval_seconds": self.engine.config.interval_seconds,
            "seed": self.engine.config.seed,
            "target_substation": self.engine.config.target_substation,
            "events_emitted": self.events_emitted,
            "last_emitted_at": self.last_emitted_at.isoformat() if self.last_emitted_at else None,
            "mqtt_connected": self.mqtt_publisher.is_connected,
            "kafka_connected": self.producer.is_connected,
            "last_error": self.last_error,
            "simulated_disclaimer": settings.simulation_mode_banner,
        }

    async def stop(self) -> None:
        self.shutdown.trigger()
        if self._task:
            try:
                async with asyncio.timeout(5.0):
                    await self._task
            except TimeoutError:
                self._task.cancel()
                with suppress(asyncio.CancelledError):
                    await self._task
        await self.mqtt_publisher.stop()
        await self.producer.stop()
        await self.redis.close()


runtime = SimulatorRuntime()


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    await runtime.start()
    yield
    await runtime.stop()


app = FastAPI(
    title="GridPulse Sensor Simulator",
    version="1.0.0",
    description="Simulated electrical grid sensor generator publishing via MQTT/Kafka.",
    lifespan=lifespan,
)


@app.get("/health", response_model=HealthResponse)
async def health() -> HealthResponse:
    return HealthResponse(status="ok", service="grid-sensor-simulator")


@app.get("/ready", response_model=HealthResponse)
async def ready() -> HealthResponse:
    redis_ok, redis_lat, redis_err = await runtime.redis.check_health()
    deps: list[DependencyStatus] = []
    if runtime.uses_mqtt:
        deps.append(
            DependencyStatus(
                name="mosquitto-mqtt",
                healthy=runtime.mqtt_publisher.is_connected,
                detail=runtime.mqtt_publisher.last_error or runtime.last_error,
            )
        )
    if runtime.uses_kafka:
        deps.append(
            DependencyStatus(
                name="kafka",
                healthy=runtime.producer.is_connected,
                detail=runtime.last_error,
            )
        )
    deps.append(
        DependencyStatus(name="redis", healthy=redis_ok, latency_ms=redis_lat, detail=redis_err)
    )
    if not runtime.transport_ready:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=HealthResponse(
                status="unready", service="grid-sensor-simulator", dependencies=deps
            ).model_dump(mode="json"),
        )
    return HealthResponse(status="ready", service="grid-sensor-simulator", dependencies=deps)


@app.get("/metrics")
async def metrics() -> Response:
    return metrics_response()


@app.get("/api/v1/simulation/status")
async def get_status() -> dict[str, Any]:
    return runtime.get_status_dict()


@app.post("/api/v1/simulation/start")
async def start_simulation(req: SimulationControlRequest | None = None) -> dict[str, Any]:
    if req:
        if req.scenario is not None:
            runtime.engine.config.scenario = req.scenario
        if req.interval_seconds is not None:
            runtime.engine.config.interval_seconds = req.interval_seconds
        if req.seed is not None:
            runtime.engine.reset_seed(req.seed)
        runtime.engine.config.target_substation = req.target_substation
    runtime.running = True
    simulator_running_gauge.set(1)
    logger.info("Simulation started", extra={"extra_fields": runtime.get_status_dict()})
    return runtime.get_status_dict()


@app.post("/api/v1/simulation/stop")
async def stop_simulation() -> dict[str, Any]:
    runtime.running = False
    simulator_running_gauge.set(0)
    logger.info("Simulation stopped")
    return runtime.get_status_dict()


@app.post("/api/v1/simulation/configure")
async def configure_simulation(req: SimulationControlRequest) -> dict[str, Any]:
    if req.scenario is not None:
        runtime.engine.config.scenario = req.scenario
    if req.interval_seconds is not None:
        runtime.engine.config.interval_seconds = req.interval_seconds
    if req.seed is not None:
        runtime.engine.reset_seed(req.seed)
    runtime.engine.config.target_substation = req.target_substation
    return runtime.get_status_dict()


@app.post("/api/v1/simulation/inject")
async def inject_anomaly(req: InjectAnomalyRequest) -> dict[str, Any]:
    if not runtime.transport_ready:
        raise HTTPException(
            status_code=503, detail=f"Simulator transport ({runtime.transport_mode}) unavailable"
        )
    total_published = 0
    for _ in range(req.burst_count):
        total_published += await runtime.emit_once(
            override_scenario=req.scenario,
            target_substation=req.substation_code,
        )
    return {
        "injected_events": total_published,
        "scenario": req.scenario.value,
        "substation_code": req.substation_code,
        "status": runtime.get_status_dict(),
    }
