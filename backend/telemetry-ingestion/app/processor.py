"""Kafka raw telemetry validation, DLQ routing, and forwarding logic."""

import json
import time
from typing import Any

from aiokafka import ConsumerRecord
from aiokafka.errors import KafkaError
from gridpulse_shared.config import Settings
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
from gridpulse_shared.reliability import RetryExhaustedError, ShutdownCoordinator, retry_async
from gridpulse_shared.schemas import TelemetryEventSchema, ValidatedTelemetryEvent
from pydantic import ValidationError

logger = get_logger(__name__)
SERVICE_NAME = "telemetry-ingestion"


class IngestionPipeline:
    """Validates raw Kafka telemetry events and forwards valid messages to validated topic."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.consumer = GridKafkaConsumer(
            settings=settings,
            topics=[settings.kafka_topic_raw],
            group_id="gridpulse-ingestion-group",
            client_suffix="ingestion-consumer",
        )
        self.producer = GridKafkaProducer(settings=settings, client_suffix="ingestion-producer")
        self.shutdown = ShutdownCoordinator()
        self.processed_count = 0
        self.dlq_count = 0
        self.last_error: str | None = None

    async def handle_raw_bytes(
        self,
        raw_value: bytes,
        *,
        topic: str,
        partition: int | None = None,
        offset: int | None = None,
        key: str | None = None,
    ) -> bool:
        """Validate one raw message. Returns True if handled (valid or DLQ'd), False if fatal."""
        start = time.perf_counter()
        telemetry_events_received_total.labels(service=SERVICE_NAME, topic=topic).inc()

        try:
            payload_dict = deserialize_json(raw_value)
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
            telemetry_events_failed_total.labels(
                service=SERVICE_NAME, reason="malformed_json"
            ).inc()
            dlq_events_total.labels(service=SERVICE_NAME, reason="malformed_json").inc()
            await self.producer.publish_dlq(
                source_service=SERVICE_NAME,
                source_topic=topic,
                partition=partition,
                offset=offset,
                message_key=key,
                error_type=type(exc).__name__,
                error_message=str(exc),
                original_payload=raw_value.decode("utf-8", errors="replace"),
            )
            self.dlq_count += 1
            return True

        try:
            event = TelemetryEventSchema.model_validate(payload_dict)
        except ValidationError as exc:
            telemetry_events_failed_total.labels(
                service=SERVICE_NAME, reason="schema_validation"
            ).inc()
            dlq_events_total.labels(service=SERVICE_NAME, reason="schema_validation").inc()
            await self.producer.publish_dlq(
                source_service=SERVICE_NAME,
                source_topic=topic,
                partition=partition,
                offset=offset,
                message_key=key,
                error_type="ValidationError",
                error_message=exc.json(),
                original_payload=payload_dict,
            )
            self.dlq_count += 1
            return True

        token_corr = correlation_id_ctx.set(event.correlation_id)
        token_evt = event_id_ctx.set(str(event.event_id))
        try:
            validated = ValidatedTelemetryEvent(
                **event.model_dump(),
                ingestion_node=SERVICE_NAME,
            )

            async def _publish_validated() -> None:
                await self.producer.publish(
                    topic=self.settings.kafka_topic_validated,
                    payload=validated.model_dump(mode="json"),
                    key=validated.substation_code,
                )

            try:
                await retry_async(
                    _publish_validated,
                    max_retries=self.settings.kafka_max_retries,
                    base_delay_seconds=self.settings.kafka_retry_base_delay_ms / 1000.0,
                    retryable_exceptions=(KafkaError, TimeoutError, OSError),
                    operation_name="publish_validated_telemetry",
                )
            except RetryExhaustedError as exc:
                telemetry_events_failed_total.labels(
                    service=SERVICE_NAME, reason="downstream_kafka_retry_exhausted"
                ).inc()
                dlq_events_total.labels(
                    service=SERVICE_NAME, reason="downstream_kafka_retry_exhausted"
                ).inc()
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

            self.processed_count += 1
            telemetry_events_processed_total.labels(
                service=SERVICE_NAME, severity="VALIDATED"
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
        handled = await self.handle_raw_bytes(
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
            "dlq_count": self.dlq_count,
            "last_error": self.last_error,
        }
