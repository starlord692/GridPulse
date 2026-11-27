"""FastAPI entrypoint, consumer loop, and transactional outbox publisher."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from typing import Any

from aiokafka.errors import KafkaError
from fastapi import FastAPI, HTTPException, Response, status
from gridpulse_shared.config import get_settings
from gridpulse_shared.database import DatabaseManager, seed_initial_data
from gridpulse_shared.logging import configure_logging, get_logger
from gridpulse_shared.metrics import (
    database_connection_status,
    kafka_connection_status,
    metrics_response,
    redis_connection_status,
)
from gridpulse_shared.redis_client import GridRedisClient
from gridpulse_shared.schemas import DependencyStatus, HealthResponse

from app.outbox import OutboxPublisher
from app.worker import SERVICE_NAME, TelemetryProcessorWorker

settings = get_settings()
configure_logging(SERVICE_NAME, settings.log_level, settings.log_format)
logger = get_logger(__name__)

db_manager = DatabaseManager(settings)
redis_client = GridRedisClient(settings)
worker = TelemetryProcessorWorker(settings=settings, db=db_manager, redis=redis_client)
outbox_publisher = OutboxPublisher(settings=settings, db=db_manager, producer=worker.producer)

_worker_task: asyncio.Task[None] | None = None
_outbox_task: asyncio.Task[None] | None = None


async def _run_worker_loop() -> None:
    lag_tick = 0
    while not worker.shutdown.is_shutting_down:
        if not worker.consumer.is_connected or not worker.producer.is_connected:
            try:
                await worker.producer.start()
                await worker.consumer.start()
                kafka_connection_status.labels(service=SERVICE_NAME).set(1)
                worker.last_error = None
            except Exception as exc:
                kafka_connection_status.labels(service=SERVICE_NAME).set(0)
                worker.last_error = str(exc)
                logger.warning("Processor waiting for Kafka: %s", exc)
                await asyncio.sleep(2.0)
                continue

        try:
            record = await worker.consumer.get_one(timeout_ms=1000)
            if record is not None:
                await worker.process_record(record)
            lag_tick += 1
            if lag_tick >= 5:
                lag_tick = 0
                await worker.update_lag_metrics()
        except KafkaError as exc:
            kafka_connection_status.labels(service=SERVICE_NAME).set(0)
            worker.last_error = str(exc)
            logger.error("Processor Kafka error: %s", exc)
            await asyncio.sleep(2.0)
        except Exception as exc:
            worker.last_error = str(exc)
            logger.error("Processor loop error: %s", exc, exc_info=True)
            await asyncio.sleep(1.0)


async def _run_outbox_loop() -> None:
    while not worker.shutdown.is_shutting_down:
        try:
            published = await outbox_publisher.publish_pending_batch()
            if published == 0:
                await asyncio.sleep(settings.outbox_poll_interval_seconds)
        except Exception as exc:
            logger.error("Outbox publisher loop error: %s", exc, exc_info=True)
            await asyncio.sleep(1.0)


async def _stop_task_gracefully(task: asyncio.Task[None] | None) -> None:
    if task is None:
        return
    try:
        async with asyncio.timeout(10.0):
            await task
    except TimeoutError:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    global _worker_task, _outbox_task
    try:
        async with db_manager.session_factory() as session:
            await seed_initial_data(session, settings)
        database_connection_status.labels(service=SERVICE_NAME).set(1)
    except Exception as exc:
        database_connection_status.labels(service=SERVICE_NAME).set(0)
        logger.warning("Initial DB check/seed deferred: %s", exc)

    _worker_task = asyncio.create_task(_run_worker_loop(), name="processor-consumer-loop")
    _outbox_task = asyncio.create_task(_run_outbox_loop(), name="processor-outbox-loop")
    yield
    worker.shutdown.trigger()
    await _stop_task_gracefully(_worker_task)
    await _stop_task_gracefully(_outbox_task)
    await worker.consumer.stop()
    await worker.producer.stop()
    await redis_client.close()
    await db_manager.close()


app = FastAPI(title="GridPulse Telemetry Processor Service", version="1.0.0", lifespan=lifespan)


@app.get("/health", response_model=HealthResponse)
async def health() -> HealthResponse:
    return HealthResponse(status="ok", service=SERVICE_NAME)


@app.get("/ready", response_model=HealthResponse)
async def ready() -> HealthResponse:
    db_ok, db_lat, db_err = await db_manager.check_health()
    redis_ok, redis_lat, redis_err = await redis_client.check_health()
    kafka_ok = worker.consumer.is_connected and worker.producer.is_connected

    database_connection_status.labels(service=SERVICE_NAME).set(1 if db_ok else 0)
    redis_connection_status.labels(service=SERVICE_NAME).set(1 if redis_ok else 0)
    kafka_connection_status.labels(service=SERVICE_NAME).set(1 if kafka_ok else 0)

    deps = [
        DependencyStatus(name="postgresql", healthy=db_ok, latency_ms=db_lat, detail=db_err),
        DependencyStatus(name="kafka", healthy=kafka_ok, detail=worker.last_error),
        DependencyStatus(name="redis", healthy=redis_ok, latency_ms=redis_lat, detail=redis_err),
    ]
    if not (db_ok and kafka_ok):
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
    st = worker.get_status()
    st["outbox_published_count"] = outbox_publisher.published_count
    st["outbox_failed_count"] = outbox_publisher.failed_count
    return st
