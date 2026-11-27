"""Alert lifecycle management, deduplication, and explicit state transitions."""

import json
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from aiokafka import ConsumerRecord
from gridpulse_shared.config import Settings
from gridpulse_shared.database import DatabaseManager
from gridpulse_shared.kafka_client import GridKafkaConsumer, GridKafkaProducer, deserialize_json
from gridpulse_shared.logging import correlation_id_ctx, event_id_ctx, get_logger
from gridpulse_shared.metrics import (
    active_alerts_total,
    alerts_created_total,
    alerts_deduplicated_total,
    dlq_events_total,
    telemetry_events_failed_total,
    telemetry_events_received_total,
)
from gridpulse_shared.models import Alert, AlertEvent, Sensor, Substation
from gridpulse_shared.redis_client import GridRedisClient
from gridpulse_shared.reliability import RetryExhaustedError, ShutdownCoordinator, retry_async
from gridpulse_shared.schemas import AlertEventPayload, AlertStatus
from pydantic import ValidationError
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError, OperationalError, SQLAlchemyError
from sqlalchemy.orm import selectinload

logger = get_logger(__name__)
SERVICE_NAME = "alert-service"

ALLOWED_ALERT_TRANSITIONS: dict[AlertStatus, set[AlertStatus]] = {
    AlertStatus.OPEN: {AlertStatus.ACKNOWLEDGED, AlertStatus.RESOLVED},
    AlertStatus.ACKNOWLEDGED: {AlertStatus.RESOLVED},
    AlertStatus.RESOLVED: set(),
}


class InvalidAlertTransitionError(ValueError):
    """Raised when an invalid alert state transition is requested."""


class AlertNotFoundError(LookupError):
    """Raised when an alert ID does not exist."""


class AlertLifecycleService:
    """Manages idempotent alert ingestion and validated state transitions."""

    def __init__(
        self,
        settings: Settings,
        db: DatabaseManager,
        redis: GridRedisClient,
        producer: GridKafkaProducer | None = None,
        consumer: GridKafkaConsumer | None = None,
    ) -> None:
        self.settings = settings
        self.db = db
        self.redis = redis
        self.producer = producer or GridKafkaProducer(settings, client_suffix="alert-producer")
        self.consumer = consumer or GridKafkaConsumer(
            settings=settings,
            topics=[settings.kafka_topic_alerts],
            group_id="gridpulse-alert-group",
            client_suffix="alert-consumer",
        )
        self.shutdown = ShutdownCoordinator()
        self.created_count = 0
        self.deduplicated_count = 0
        self.dlq_count = 0
        self.last_error: str | None = None

    async def refresh_active_alert_gauges(self) -> None:
        try:
            async with self.db.session_factory() as session:
                for sev in ("WARNING", "CRITICAL"):
                    cnt = await session.scalar(
                        select(func.count(Alert.id)).where(
                            Alert.status.in_(["OPEN", "ACKNOWLEDGED"]),
                            Alert.severity == sev,
                        )
                    )
                    active_alerts_total.labels(severity=sev).set(int(cnt or 0))
        except Exception as exc:
            logger.debug("Unable to refresh active alert gauges: %s", exc)

    async def create_alert_idempotently(
        self, payload: AlertEventPayload
    ) -> tuple[Alert | None, bool]:
        """Insert a new alert if dedup_key is unseen. Returns (alert, created)."""
        async with self.db.session_factory() as session:
            existing = await session.scalar(
                select(Alert).where(Alert.dedup_key == payload.dedup_key)
            )
            if existing is not None:
                alerts_deduplicated_total.labels(category=payload.category.value).inc()
                return existing, False

            substation = await session.scalar(
                select(Substation).where(Substation.code == payload.substation_code)
            )
            sensor = await session.scalar(
                select(Sensor).where(Sensor.sensor_code == payload.sensor_code)
            )
            if substation is None or sensor is None:
                raise ValueError(
                    f"Unknown substation/sensor for alert: "
                    f"{payload.substation_code}/{payload.sensor_code}"
                )

            alert = Alert(
                dedup_key=payload.dedup_key,
                event_id=payload.event_id,
                substation_id=substation.id,
                sensor_id=sensor.id,
                severity=payload.severity.value,
                category=payload.category.value,
                status=AlertStatus.OPEN.value,
                title=payload.title,
                description=payload.description,
                metric_name=payload.metric_name,
                observed_value=payload.observed_value,
                threshold_value=payload.threshold_value,
                triggered_at=payload.triggered_at,
            )
            session.add(alert)
            try:
                await session.flush()
            except IntegrityError:
                await session.rollback()
                alerts_deduplicated_total.labels(category=payload.category.value).inc()
                existing_after = await session.scalar(
                    select(Alert).where(Alert.dedup_key == payload.dedup_key)
                )
                return existing_after, False

            session.add(
                AlertEvent(
                    alert_id=alert.id,
                    previous_status=None,
                    new_status=AlertStatus.OPEN.value,
                    actor="alert-service",
                    note=f"Triggered by telemetry event {payload.event_id}",
                    occurred_at=payload.triggered_at,
                )
            )
            await session.commit()
            await session.refresh(alert)
            alerts_created_total.labels(
                severity=payload.severity.value, category=payload.category.value
            ).inc()
            return alert, True

    async def transition_alert(
        self,
        alert_id: UUID,
        target_status: AlertStatus,
        actor: str,
        note: str | None = None,
    ) -> Alert:
        """Transition alert state with explicit validation and immutable history record."""
        async with self.db.session_factory() as session:
            alert = await session.scalar(
                select(Alert).options(selectinload(Alert.history)).where(Alert.id == alert_id)
            )
            if alert is None:
                raise AlertNotFoundError(f"Alert {alert_id} not found")

            current_status = AlertStatus(alert.status)
            allowed = ALLOWED_ALERT_TRANSITIONS[current_status]
            if target_status not in allowed:
                raise InvalidAlertTransitionError(
                    f"Cannot transition alert from {current_status.value} to {target_status.value}"
                )

            now = datetime.now(UTC)
            alert.status = target_status.value
            if target_status == AlertStatus.ACKNOWLEDGED:
                alert.acknowledged_at = now
                alert.acknowledged_by = actor
            elif target_status == AlertStatus.RESOLVED:
                if alert.acknowledged_at is None:
                    alert.acknowledged_at = now
                    alert.acknowledged_by = actor
                alert.resolved_at = now
                alert.resolved_by = actor

            session.add(
                AlertEvent(
                    alert_id=alert.id,
                    previous_status=current_status.value,
                    new_status=target_status.value,
                    actor=actor,
                    note=note,
                    occurred_at=now,
                )
            )
            await session.commit()
            await session.refresh(alert)

        await self.refresh_active_alert_gauges()
        await self.redis.publish_ws_event(
            "alert.updated",
            {
                "id": str(alert.id),
                "status": alert.status,
                "severity": alert.severity,
                "category": alert.category,
                "title": alert.title,
                "acknowledged_by": alert.acknowledged_by,
                "resolved_by": alert.resolved_by,
                "updated_at": datetime.now(UTC).isoformat(),
            },
        )
        return alert

    async def process_payload(
        self,
        raw_bytes: bytes,
        *,
        topic: str,
        partition: int | None = None,
        offset: int | None = None,
        key: str | None = None,
    ) -> bool:
        telemetry_events_received_total.labels(service=SERVICE_NAME, topic=topic).inc()
        try:
            payload_dict = deserialize_json(raw_bytes)
            alert_payload = AlertEventPayload.model_validate(payload_dict)
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError, ValidationError) as exc:
            telemetry_events_failed_total.labels(service=SERVICE_NAME, reason="invalid_alert").inc()
            dlq_events_total.labels(service=SERVICE_NAME, reason="invalid_alert").inc()
            if self.producer.is_connected:
                await self.producer.publish_dlq(
                    source_service=SERVICE_NAME,
                    source_topic=topic,
                    partition=partition,
                    offset=offset,
                    message_key=key,
                    error_type=type(exc).__name__,
                    error_message=str(exc),
                    original_payload=raw_bytes.decode("utf-8", errors="replace"),
                )
            self.dlq_count += 1
            return True

        token_corr = correlation_id_ctx.set(alert_payload.correlation_id)
        token_evt = event_id_ctx.set(str(alert_payload.event_id))
        try:

            async def _op() -> tuple[Alert | None, bool]:
                return await self.create_alert_idempotently(alert_payload)

            try:
                (alert, created), _retries = await retry_async(
                    _op,
                    max_retries=self.settings.kafka_max_retries,
                    base_delay_seconds=self.settings.kafka_retry_base_delay_ms / 1000.0,
                    retryable_exceptions=(OperationalError, SQLAlchemyError, TimeoutError, OSError),
                    operation_name="create_alert",
                )
            except RetryExhaustedError as exc:
                telemetry_events_failed_total.labels(
                    service=SERVICE_NAME, reason="db_retry_exhausted"
                ).inc()
                dlq_events_total.labels(service=SERVICE_NAME, reason="db_retry_exhausted").inc()
                if self.producer.is_connected:
                    await self.producer.publish_dlq(
                        source_service=SERVICE_NAME,
                        source_topic=topic,
                        partition=partition,
                        offset=offset,
                        message_key=key,
                        error_type=type(exc.last_error).__name__,
                        error_message=str(exc),
                        retry_count=exc.attempts,
                        original_payload=payload_dict,
                    )
                self.dlq_count += 1
                return True

            if created and alert is not None:
                self.created_count += 1
                await self.refresh_active_alert_gauges()
                await self.redis.publish_ws_event(
                    "alert.created",
                    {
                        "id": str(alert.id),
                        "substation_code": alert_payload.substation_code,
                        "sensor_code": alert_payload.sensor_code,
                        "severity": alert.severity,
                        "category": alert.category,
                        "status": alert.status,
                        "title": alert.title,
                        "description": alert.description,
                        "observed_value": alert.observed_value,
                        "threshold_value": alert.threshold_value,
                        "triggered_at": alert.triggered_at.isoformat(),
                    },
                )
            else:
                self.deduplicated_count += 1
            return True
        finally:
            correlation_id_ctx.reset(token_corr)
            event_id_ctx.reset(token_evt)

    async def process_record(self, record: ConsumerRecord) -> None:
        key = record.key.decode("utf-8", errors="replace") if record.key else None
        raw_bytes = record.value if isinstance(record.value, bytes) else b""
        handled = await self.process_payload(
            raw_bytes,
            topic=record.topic,
            partition=record.partition,
            offset=record.offset,
            key=key,
        )
        if handled:
            await self.consumer.commit_record(record)

    def get_status(self) -> dict[str, Any]:
        return {
            "service": SERVICE_NAME,
            "kafka_consumer_connected": self.consumer.is_connected,
            "kafka_producer_connected": self.producer.is_connected,
            "created_count": self.created_count,
            "deduplicated_count": self.deduplicated_count,
            "dlq_count": self.dlq_count,
            "last_error": self.last_error,
        }
