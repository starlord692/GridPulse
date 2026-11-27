"""Telemetry processing worker: anomaly detection, atomic DB + outbox persistence."""

import json
import time
from decimal import Decimal
from typing import Any
from uuid import UUID

from aiokafka import ConsumerRecord
from gridpulse_shared.anomaly import AnomalyThresholds, evaluate_telemetry
from gridpulse_shared.config import Settings
from gridpulse_shared.database import DatabaseManager
from gridpulse_shared.kafka_client import GridKafkaConsumer, GridKafkaProducer, deserialize_json
from gridpulse_shared.logging import correlation_id_ctx, event_id_ctx, get_logger
from gridpulse_shared.metrics import (
    dlq_events_total,
    kafka_consumer_lag,
    telemetry_events_failed_total,
    telemetry_events_processed_total,
    telemetry_events_received_total,
    telemetry_processing_duration_seconds,
)
from gridpulse_shared.models import (
    OutboxEvent,
    Sensor,
    Substation,
    TelemetryEvent,
    TelemetryReading,
)
from gridpulse_shared.redis_client import GridRedisClient
from gridpulse_shared.reliability import RetryExhaustedError, ShutdownCoordinator, retry_async
from gridpulse_shared.schemas import (
    AlertEventPayload,
    AnomalyFinding,
    ProcessedTelemetryEvent,
    SeverityLevel,
    ValidatedTelemetryEvent,
)
from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError, OperationalError, SQLAlchemyError

logger = get_logger(__name__)
SERVICE_NAME = "telemetry-processor"


class TelemetryProcessorWorker:
    """Consumes validated telemetry, persists DB + outbox atomically, and updates live cache."""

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
        self.thresholds = AnomalyThresholds.from_settings(settings)
        self.producer = producer or GridKafkaProducer(settings, client_suffix="processor-producer")
        self.consumer = consumer or GridKafkaConsumer(
            settings=settings,
            topics=[settings.kafka_topic_validated],
            group_id="gridpulse-processor-group",
            client_suffix="processor-consumer",
        )
        self.shutdown = ShutdownCoordinator()
        self.processed_count = 0
        self.deduplicated_count = 0
        self.dlq_count = 0
        self.last_error: str | None = None

    async def _persist_idempotently(
        self,
        processed_event: ProcessedTelemetryEvent,
        findings: list[AnomalyFinding],
        *,
        kafka_topic: str | None = None,
        kafka_partition: int | None = None,
        kafka_offset: int | None = None,
    ) -> bool:
        """Persist event, reading, and outbox_events in one atomic DB transaction.

        Returns True if newly inserted, False if event_id already existed (idempotent skip).
        """
        async with self.db.session_factory() as session:
            existing_id = await session.scalar(
                select(TelemetryEvent.id).where(TelemetryEvent.event_id == processed_event.event_id)
            )
            if existing_id is not None:
                return False

            substation = await session.scalar(
                select(Substation).where(Substation.code == processed_event.substation_code)
            )
            if substation is None:
                substation = Substation(
                    code=processed_event.substation_code,
                    name=f"Substation {processed_event.substation_code}",
                    region="Dynamic Grid Region",
                    status="ONLINE",
                )
                session.add(substation)
                await session.flush()

            sensor = await session.scalar(
                select(Sensor).where(Sensor.sensor_code == processed_event.sensor_code)
            )
            if sensor is None:
                sensor = Sensor(
                    substation_id=substation.id,
                    sensor_code=processed_event.sensor_code,
                    sensor_type=processed_event.sensor_type,
                    bay_name="Auto-Registered Bay",
                    status="ACTIVE",
                )
                session.add(sensor)
                await session.flush()

            db_event = TelemetryEvent(
                event_id=processed_event.event_id,
                correlation_id=processed_event.correlation_id,
                substation_code=processed_event.substation_code,
                sensor_code=processed_event.sensor_code,
                source_service=processed_event.source_service,
                schema_version=processed_event.schema_version,
                kafka_topic=kafka_topic,
                kafka_partition=kafka_partition,
                kafka_offset=kafka_offset,
                severity=processed_event.severity.value,
                event_timestamp=processed_event.timestamp,
                processed_at=processed_event.processed_at,
                raw_metadata=processed_event.metadata,
            )
            session.add(db_event)
            try:
                await session.flush()
            except IntegrityError:
                await session.rollback()
                return False

            m = processed_event.measurements
            db_reading = TelemetryReading(
                telemetry_event_id=db_event.id,
                substation_id=substation.id,
                sensor_id=sensor.id,
                voltage_kv=Decimal(str(m.voltage_kv)),
                current_a=Decimal(str(m.current_a)),
                frequency_hz=Decimal(str(m.frequency_hz)),
                active_power_mw=Decimal(str(m.active_power_mw)),
                reactive_power_mvar=Decimal(str(m.reactive_power_mvar)),
                power_factor=Decimal(str(m.power_factor)),
                temperature_c=Decimal(str(m.temperature_c)),
                anomaly_score=processed_event.anomaly_score,
                severity=processed_event.severity.value,
                recorded_at=processed_event.timestamp,
            )
            session.add(db_reading)

            substation.last_telemetry_at = processed_event.timestamp
            if processed_event.severity == SeverityLevel.CRITICAL:
                substation.status = "CRITICAL"
            elif processed_event.severity == SeverityLevel.WARNING:
                substation.status = "WARNING"
            else:
                substation.status = "ONLINE"

            sensor.last_seen_at = processed_event.timestamp
            sensor.status = (
                "ACTIVE" if processed_event.severity == SeverityLevel.NORMAL else "DEGRADED"
            )

            # Transactional outbox records committed atomically with the reading
            event_uuid = UUID(str(processed_event.event_id))
            session.add(
                OutboxEvent(
                    aggregate_type="telemetry_event",
                    aggregate_id=event_uuid,
                    topic=self.settings.kafka_topic_processed,
                    partition_key=processed_event.substation_code,
                    event_type="telemetry.processed",
                    payload=processed_event.model_dump(mode="json"),
                    status="PENDING",
                    max_retries=self.settings.outbox_max_retries,
                )
            )

            for finding in findings:
                if finding.severity in (SeverityLevel.WARNING, SeverityLevel.CRITICAL):
                    alert_payload = AlertEventPayload(
                        event_id=event_uuid,
                        correlation_id=processed_event.correlation_id,
                        dedup_key=f"{processed_event.event_id}:{finding.category.value}",
                        substation_code=processed_event.substation_code,
                        sensor_code=processed_event.sensor_code,
                        severity=finding.severity,
                        category=finding.category,
                        title=(
                            f"{finding.category.value.replace('_', ' ').title()} "
                            f"on {processed_event.substation_code}"
                        ),
                        description=finding.message,
                        metric_name=finding.metric,
                        observed_value=finding.observed_value,
                        threshold_value=finding.threshold_value,
                        triggered_at=processed_event.timestamp,
                    )
                    session.add(
                        OutboxEvent(
                            aggregate_type="alert_trigger",
                            aggregate_id=event_uuid,
                            topic=self.settings.kafka_topic_alerts,
                            partition_key=processed_event.substation_code,
                            event_type=f"alert.{finding.category.value.lower()}",
                            payload=alert_payload.model_dump(mode="json"),
                            status="PENDING",
                            max_retries=self.settings.outbox_max_retries,
                        )
                    )

            await session.commit()
            return True

    async def process_payload(
        self,
        raw_bytes: bytes,
        *,
        topic: str,
        partition: int | None = None,
        offset: int | None = None,
        key: str | None = None,
        publish_downstream: bool = True,
    ) -> bool:
        """Validate, classify, and atomically persist telemetry + outbox records."""
        start = time.perf_counter()
        telemetry_events_received_total.labels(service=SERVICE_NAME, topic=topic).inc()

        try:
            payload_dict = deserialize_json(raw_bytes)
            validated = ValidatedTelemetryEvent.model_validate(payload_dict)
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError, ValidationError) as exc:
            telemetry_events_failed_total.labels(
                service=SERVICE_NAME, reason="invalid_payload"
            ).inc()
            dlq_events_total.labels(service=SERVICE_NAME, reason="invalid_payload").inc()
            if publish_downstream and self.producer.is_connected:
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

        token_corr = correlation_id_ctx.set(validated.correlation_id)
        token_evt = event_id_ctx.set(str(validated.event_id))
        try:
            severity, score, findings = evaluate_telemetry(validated.measurements, self.thresholds)
            processed_event = ProcessedTelemetryEvent(
                **validated.model_dump(),
                severity=severity,
                anomaly_score=score,
                findings=findings,
            )

            async def _db_op() -> bool:
                return await self._persist_idempotently(
                    processed_event,
                    findings,
                    kafka_topic=topic,
                    kafka_partition=partition,
                    kafka_offset=offset,
                )

            try:
                inserted, _retries = await retry_async(
                    _db_op,
                    max_retries=self.settings.kafka_max_retries,
                    base_delay_seconds=self.settings.kafka_retry_base_delay_ms / 1000.0,
                    retryable_exceptions=(OperationalError, SQLAlchemyError, TimeoutError, OSError),
                    operation_name="persist_telemetry_reading",
                )
            except RetryExhaustedError as exc:
                telemetry_events_failed_total.labels(
                    service=SERVICE_NAME, reason="db_retry_exhausted"
                ).inc()
                dlq_events_total.labels(service=SERVICE_NAME, reason="db_retry_exhausted").inc()
                if publish_downstream and self.producer.is_connected:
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

            if not inserted:
                self.deduplicated_count += 1
                logger.info(
                    "Duplicate telemetry event skipped via idempotency",
                    extra={"extra_fields": {"event_id": str(processed_event.event_id)}},
                )
                return True

            # Update Redis snapshot cache and publish live WS event (best-effort)
            snapshot = {
                "event_id": str(processed_event.event_id),
                "substation_code": processed_event.substation_code,
                "sensor_code": processed_event.sensor_code,
                "timestamp": processed_event.timestamp.isoformat(),
                "severity": processed_event.severity.value,
                "anomaly_score": processed_event.anomaly_score,
                "measurements": processed_event.measurements.model_dump(),
            }
            await self.redis.set_json(
                f"gridpulse:substation:{processed_event.substation_code}:latest",
                snapshot,
                ttl_seconds=120,
            )
            await self.redis.publish_ws_event("telemetry.reading", snapshot)

            self.processed_count += 1
            telemetry_events_processed_total.labels(
                service=SERVICE_NAME, severity=processed_event.severity.value
            ).inc()
            return True
        finally:
            telemetry_processing_duration_seconds.labels(service=SERVICE_NAME).observe(
                time.perf_counter() - start
            )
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

    async def update_lag_metrics(self) -> None:
        lags = await self.consumer.compute_lag()
        for (topic, partition), lag in lags.items():
            kafka_consumer_lag.labels(
                service=SERVICE_NAME, topic=topic, partition=str(partition)
            ).set(lag)

    def get_status(self) -> dict[str, Any]:
        return {
            "service": SERVICE_NAME,
            "kafka_consumer_connected": self.consumer.is_connected,
            "kafka_producer_connected": self.producer.is_connected,
            "processed_count": self.processed_count,
            "deduplicated_count": self.deduplicated_count,
            "dlq_count": self.dlq_count,
            "last_error": self.last_error,
        }
