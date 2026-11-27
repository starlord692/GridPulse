"""FastAPI entrypoint and Kafka consumer loop for the Telemetry Ingestion Service."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from typing import Any

from aiokafka.errors import KafkaError
from fastapi import FastAPI, HTTPException, Response, status
from gridpulse_shared.config import get_settings
from gridpulse_shared.logging import configure_logging, get_logger
from gridpulse_shared.metrics import kafka_connection_status, metrics_response
from gridpulse_shared.schemas import DependencyStatus, HealthResponse

from app.processor import SERVICE_NAME, IngestionPipeline

settings = get_settings()
configure_logging(SERVICE_NAME, settings.log_level, settings.log_format)
logger = get_logger(__name__)

pipeline = IngestionPipeline(settings)
_worker_task: asyncio.Task[None] | None = None


async def _run_consumer_loop() -> None:
    lag_tick = 0
    while not pipeline.shutdown.is_shutting_down:
        if not pipeline.consumer.is_connected or not pipeline.producer.is_connected:
            try:
                await pipeline.producer.start()
                await pipeline.consumer.start()
                kafka_connection_status.labels(service=SERVICE_NAME).set(1)
                pipeline.last_error = None
            except Exception as exc:
                kafka_connection_status.labels(service=SERVICE_NAME).set(0)
                pipeline.last_error = str(exc)
                logger.warning("Ingestion waiting for Kafka: %s", exc)
                await asyncio.sleep(2.0)
                continue

        try:
            record = await pipeline.consumer.get_one(timeout_ms=1000)
            if record is not None:
                await pipeline.process_record(record)
            lag_tick += 1
            if lag_tick >= 5:
                lag_tick = 0
                await pipeline.update_lag_metrics()
        except KafkaError as exc:
            kafka_connection_status.labels(service=SERVICE_NAME).set(0)
            pipeline.last_error = str(exc)
            logger.error("Ingestion Kafka error: %s", exc)
            await asyncio.sleep(2.0)
        except Exception as exc:
            pipeline.last_error = str(exc)
            logger.error("Ingestion consumer loop error: %s", exc, exc_info=True)
            await asyncio.sleep(1.0)


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    global _worker_task
    _worker_task = asyncio.create_task(_run_consumer_loop(), name="ingestion-consumer-loop")
    yield
    pipeline.shutdown.trigger()
    if _worker_task:
        try:
            await asyncio.wait_for(_worker_task, timeout=10.0)
        except TimeoutError:
            _worker_task.cancel()
            with suppress(asyncio.CancelledError):
                await _worker_task
    await pipeline.consumer.stop()
    await pipeline.producer.stop()


app = FastAPI(title="GridPulse Telemetry Ingestion Service", version="1.0.0", lifespan=lifespan)


@app.get("/health", response_model=HealthResponse)
async def health() -> HealthResponse:
    return HealthResponse(status="ok", service=SERVICE_NAME)


@app.get("/ready", response_model=HealthResponse)
async def ready() -> HealthResponse:
    kafka_ok = pipeline.consumer.is_connected and pipeline.producer.is_connected
    deps = [DependencyStatus(name="kafka", healthy=kafka_ok, detail=pipeline.last_error)]
    if not kafka_ok:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=HealthResponse(
                status="unready", service=SERVICE_NAME, dependencies=deps
            ).model_dump(mode="json"),
        )
    return HealthResponse(status="ready", service=SERVICE_NAME, dependencies=deps)


@app.get("/metrics")
async def metrics() -> Response:
    return metrics_response()


@app.get("/status")
async def service_status() -> dict[str, Any]:
    return pipeline.get_status()
