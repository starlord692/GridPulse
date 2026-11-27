"""Apache Kafka async producer and consumer wrappers with manual commits and DLQ support."""

import json
from typing import Any

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRecord, TopicPartition
from aiokafka.errors import KafkaError

from gridpulse_shared.config import Settings
from gridpulse_shared.logging import get_logger
from gridpulse_shared.schemas import DLQEnvelope

logger = get_logger(__name__)


def serialize_json(payload: dict[str, Any]) -> bytes:
    return json.dumps(payload, default=str).encode("utf-8")


def deserialize_json(raw: bytes) -> dict[str, Any]:
    loaded = json.loads(raw.decode("utf-8"))
    if not isinstance(loaded, dict):
        raise ValueError("Expected JSON object payload")
    return loaded


class GridKafkaProducer:
    """Idempotent Kafka producer using substation_code keys for partition ordering."""

    def __init__(self, settings: Settings, client_suffix: str = "producer") -> None:
        self.settings = settings
        self.client_id = f"{settings.kafka_client_id}-{client_suffix}"
        self._producer: AIOKafkaProducer | None = None
        self._started = False

    @property
    def is_connected(self) -> bool:
        return self._started and self._producer is not None

    async def start(self) -> None:
        if self._started:
            return
        self._producer = AIOKafkaProducer(
            bootstrap_servers=self.settings.kafka_bootstrap_servers,
            client_id=self.client_id,
            acks="all",
            enable_idempotence=True,
            request_timeout_ms=self.settings.kafka_request_timeout_ms,
            retry_backoff_ms=self.settings.kafka_retry_base_delay_ms,
        )
        await self._producer.start()
        self._started = True
        logger.info(
            "Kafka producer started",
            extra={"extra_fields": {"bootstrap_servers": self.settings.kafka_bootstrap_servers}},
        )

    async def stop(self) -> None:
        if self._producer is not None:
            try:
                await self._producer.stop()
            finally:
                self._started = False
                self._producer = None
                logger.info("Kafka producer stopped")

    async def publish(
        self,
        topic: str,
        payload: dict[str, Any],
        key: str | None = None,
        headers: list[tuple[str, bytes]] | None = None,
    ) -> None:
        if not self._started or self._producer is None:
            raise RuntimeError("Kafka producer is not started")
        key_bytes = key.encode("utf-8") if key else None
        await self._producer.send_and_wait(
            topic=topic,
            value=serialize_json(payload),
            key=key_bytes,
            headers=headers,
        )

    async def publish_dlq(
        self,
        *,
        source_service: str,
        source_topic: str,
        error_type: str,
        error_message: str,
        original_payload: Any,
        partition: int | None = None,
        offset: int | None = None,
        message_key: str | None = None,
        retry_count: int = 0,
    ) -> None:
        envelope = DLQEnvelope(
            source_service=source_service,
            source_topic=source_topic,
            partition=partition,
            offset=offset,
            message_key=message_key,
            error_type=error_type,
            error_message=error_message,
            retry_count=retry_count,
            original_payload=original_payload,
        )
        await self.publish(
            topic=self.settings.kafka_topic_dlq,
            payload=envelope.model_dump(mode="json"),
            key=message_key,
        )
        logger.warning(
            "Routed message to dead-letter queue",
            extra={
                "extra_fields": {
                    "dlq_id": str(envelope.dlq_id),
                    "source_topic": source_topic,
                    "error_type": error_type,
                    "retry_count": retry_count,
                }
            },
        )


class GridKafkaConsumer:
    """Kafka consumer configured for manual offset commits (at-least-once semantics)."""

    def __init__(
        self,
        settings: Settings,
        topics: list[str],
        group_id: str,
        client_suffix: str = "consumer",
    ) -> None:
        self.settings = settings
        self.topics = topics
        self.group_id = group_id
        self.client_id = f"{settings.kafka_client_id}-{client_suffix}"
        self._consumer: AIOKafkaConsumer | None = None
        self._started = False

    @property
    def is_connected(self) -> bool:
        return self._started and self._consumer is not None

    async def start(self) -> None:
        if self._started:
            return
        self._consumer = AIOKafkaConsumer(
            *self.topics,
            bootstrap_servers=self.settings.kafka_bootstrap_servers,
            group_id=self.group_id,
            client_id=self.client_id,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            request_timeout_ms=self.settings.kafka_request_timeout_ms,
            session_timeout_ms=15000,
            heartbeat_interval_ms=3000,
        )
        await self._consumer.start()
        self._started = True
        logger.info(
            "Kafka consumer started",
            extra={"extra_fields": {"topics": self.topics, "group_id": self.group_id}},
        )

    async def stop(self) -> None:
        if self._consumer is not None:
            try:
                await self._consumer.stop()
            finally:
                self._started = False
                self._consumer = None
                logger.info("Kafka consumer stopped")

    async def get_one(self, timeout_ms: int = 1000) -> ConsumerRecord | None:
        if not self._started or self._consumer is None:
            raise RuntimeError("Kafka consumer is not started")
        batch = await self._consumer.getmany(timeout_ms=timeout_ms, max_records=1)
        for _tp, records in batch.items():
            if records:
                return records[0]
        return None

    async def commit_record(self, record: ConsumerRecord) -> None:
        if not self._started or self._consumer is None:
            raise RuntimeError("Kafka consumer is not started")
        tp = TopicPartition(record.topic, record.partition)
        await self._consumer.commit({tp: record.offset + 1})

    async def compute_lag(self) -> dict[tuple[str, int], int]:
        """Estimate lag across assigned partitions."""
        if not self._started or self._consumer is None:
            return {}
        lags: dict[tuple[str, int], int] = {}
        try:
            assigned = self._consumer.assignment()
            if not assigned:
                return {}
            end_offsets = await self._consumer.end_offsets(list(assigned))
            for tp in assigned:
                pos = await self._consumer.position(tp)
                high_watermark = end_offsets.get(tp, pos)
                lags[(tp.topic, tp.partition)] = max(0, high_watermark - pos)
        except KafkaError as exc:
            logger.debug("Unable to compute Kafka consumer lag: %s", exc)
        return lags
