"""FastAPI entrypoint and Kafka consumer for the Alert Service."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from typing import Any
from uuid import UUID

from aiokafka.errors import KafkaError
from fastapi import FastAPI, HTTPException, Query, Response, status
from gridpulse_shared.config import get_settings
from gridpulse_shared.database import DatabaseManager
from gridpulse_shared.logging import configure_logging, get_logger
from gridpulse_shared.metrics import (
    database_connection_status,
    kafka_connection_status,
    metrics_response,
    redis_connection_status,
)
from gridpulse_shared.models import Alert
from gridpulse_shared.redis_client import GridRedisClient
from gridpulse_shared.schemas import AlertStatus, DependencyStatus, HealthResponse
from pydantic import BaseModel
from sqlalchemy import desc, select
from sqlalchemy.orm import selectinload

from app.service import (
    SERVICE_NAME,
    AlertLifecycleService,
    AlertNotFoundError,
    InvalidAlertTransitionError,
)

settings = get_settings()
configure_logging(SERVICE_NAME, settings.log_level, settings.log_format)
logger = get_logger(__name__)

db_manager = DatabaseManager(settings)
redis_client = GridRedisClient(settings)
alert_service = AlertLifecycleService(settings=settings, db=db_manager, redis=redis_client)
_worker_task: asyncio.Task[None] | None = None


class AlertTransitionRequest(BaseModel):
    actor: str
    note: str | None = None


async def _run_alert_loop() -> None:
    while not alert_service.shutdown.is_shutting_down:
        if not alert_service.consumer.is_connected or not alert_service.producer.is_connected:
            try:
                await alert_service.producer.start()
                await alert_service.consumer.start()
                kafka_connection_status.labels(service=SERVICE_NAME).set(1)
                alert_service.last_error = None
            except Exception as exc:
                kafka_connection_status.labels(service=SERVICE_NAME).set(0)
                alert_service.last_error = str(exc)
                logger.warning("Alert service waiting for Kafka: %s", exc)
                await asyncio.sleep(2.0)
                continue

        try:
            record = await alert_service.consumer.get_one(timeout_ms=1000)
            if record is not None:
                await alert_service.process_record(record)
        except KafkaError as exc:
            kafka_connection_status.labels(service=SERVICE_NAME).set(0)
            alert_service.last_error = str(exc)
            logger.error("Alert consumer Kafka error: %s", exc)
            await asyncio.sleep(2.0)
        except Exception as exc:
            alert_service.last_error = str(exc)
            logger.error("Alert consumer loop error: %s", exc, exc_info=True)
            await asyncio.sleep(1.0)


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    global _worker_task
    await alert_service.refresh_active_alert_gauges()
    _worker_task = asyncio.create_task(_run_alert_loop(), name="alert-consumer-loop")
    yield
    alert_service.shutdown.trigger()
    if _worker_task:
        try:
            await asyncio.wait_for(_worker_task, timeout=10.0)
        except TimeoutError:
            _worker_task.cancel()
            with suppress(asyncio.CancelledError):
                await _worker_task
    await alert_service.consumer.stop()
    await alert_service.producer.stop()
    await redis_client.close()
    await db_manager.close()


app = FastAPI(title="GridPulse Alert Service", version="1.0.0", lifespan=lifespan)


@app.get("/health", response_model=HealthResponse)
async def health() -> HealthResponse:
    return HealthResponse(status="ok", service=SERVICE_NAME)


@app.get("/ready", response_model=HealthResponse)
async def ready() -> HealthResponse:
    db_ok, db_lat, db_err = await db_manager.check_health()
    redis_ok, redis_lat, redis_err = await redis_client.check_health()
    kafka_ok = alert_service.consumer.is_connected and alert_service.producer.is_connected

    database_connection_status.labels(service=SERVICE_NAME).set(1 if db_ok else 0)
    redis_connection_status.labels(service=SERVICE_NAME).set(1 if redis_ok else 0)
    kafka_connection_status.labels(service=SERVICE_NAME).set(1 if kafka_ok else 0)

    deps = [
        DependencyStatus(name="postgresql", healthy=db_ok, latency_ms=db_lat, detail=db_err),
        DependencyStatus(name="kafka", healthy=kafka_ok, detail=alert_service.last_error),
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
    return alert_service.get_status()


@app.get("/api/v1/alerts")
async def list_alerts(
    alert_status: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
) -> list[dict[str, Any]]:
    async with db_manager.session_factory() as session:
        stmt = select(Alert).order_by(desc(Alert.triggered_at)).limit(limit)
        if alert_status:
            stmt = stmt.where(Alert.status == alert_status)
        rows = (await session.scalars(stmt)).all()
        return [
            {
                "id": str(a.id),
                "event_id": str(a.event_id),
                "substation_id": str(a.substation_id),
                "sensor_id": str(a.sensor_id),
                "severity": a.severity,
                "category": a.category,
                "status": a.status,
                "title": a.title,
                "description": a.description,
                "metric_name": a.metric_name,
                "observed_value": a.observed_value,
                "threshold_value": a.threshold_value,
                "triggered_at": a.triggered_at.isoformat(),
                "acknowledged_at": a.acknowledged_at.isoformat() if a.acknowledged_at else None,
                "acknowledged_by": a.acknowledged_by,
                "resolved_at": a.resolved_at.isoformat() if a.resolved_at else None,
                "resolved_by": a.resolved_by,
            }
            for a in rows
        ]


@app.post("/api/v1/alerts/{alert_id}/acknowledge")
async def acknowledge_alert(alert_id: UUID, req: AlertTransitionRequest) -> dict[str, Any]:
    try:
        alert = await alert_service.transition_alert(
            alert_id=alert_id,
            target_status=AlertStatus.ACKNOWLEDGED,
            actor=req.actor,
            note=req.note,
        )
    except AlertNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except InvalidAlertTransitionError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return {"id": str(alert.id), "status": alert.status, "acknowledged_by": alert.acknowledged_by}


@app.post("/api/v1/alerts/{alert_id}/resolve")
async def resolve_alert(alert_id: UUID, req: AlertTransitionRequest) -> dict[str, Any]:
    try:
        alert = await alert_service.transition_alert(
            alert_id=alert_id,
            target_status=AlertStatus.RESOLVED,
            actor=req.actor,
            note=req.note,
        )
    except AlertNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except InvalidAlertTransitionError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return {"id": str(alert.id), "status": alert.status, "resolved_by": alert.resolved_by}


@app.get("/api/v1/alerts/{alert_id}/history")
async def alert_history(alert_id: UUID) -> dict[str, Any]:
    async with db_manager.session_factory() as session:
        alert = await session.scalar(
            select(Alert).options(selectinload(Alert.history)).where(Alert.id == alert_id)
        )
        if alert is None:
            raise HTTPException(status_code=404, detail="Alert not found")
        return {
            "id": str(alert.id),
            "status": alert.status,
            "history": [
                {
                    "id": str(h.id),
                    "previous_status": h.previous_status,
                    "new_status": h.new_status,
                    "actor": h.actor,
                    "note": h.note,
                    "occurred_at": h.occurred_at.isoformat(),
                }
                for h in sorted(alert.history, key=lambda x: x.occurred_at)
            ],
        }
