"""Transactional Outbox Publisher for guaranteed downstream Kafka publication."""

import random
from datetime import UTC, datetime, timedelta
from uuid import uuid4

from gridpulse_shared.config import Settings
from gridpulse_shared.database import DatabaseManager
from gridpulse_shared.kafka_client import GridKafkaProducer
from gridpulse_shared.logging import get_logger
from gridpulse_shared.metrics import (
    outbox_events_failed_total,
    outbox_events_published_total,
    outbox_pending_gauge,
)
from gridpulse_shared.models import OutboxEvent
from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

logger = get_logger(__name__)
SERVICE_NAME = "telemetry-processor"


class OutboxPublisher:
    """Polls outbox_events, claims batches safely across instances, and publishes to Kafka."""

    def __init__(
        self,
        settings: Settings,
        db: DatabaseManager,
        producer: GridKafkaProducer,
        publisher_id: str | None = None,
        rng: random.Random | None = None,
    ) -> None:
        self.settings = settings
        self.db = db
        self.producer = producer
        self.publisher_id = publisher_id or f"outbox-{uuid4().hex[:8]}"
        self._rng = rng or random.Random()
        self.published_count = 0
        self.failed_count = 0

    def _compute_next_attempt(self, retry_count: int) -> datetime:
        base = self.settings.kafka_retry_base_delay_ms / 1000.0
        cap = min(30.0, base * (2 ** min(retry_count, 8)))
        delay = self._rng.uniform(cap * 0.5, cap)
        return datetime.now(UTC) + timedelta(seconds=delay)

    async def _claim_batch(self, session: AsyncSession) -> list[OutboxEvent]:
        """Claim pending or stale-locked outbox rows without holding DB locks over network I/O."""
        now = datetime.now(UTC)
        stale_cutoff = now - timedelta(seconds=self.settings.outbox_lease_seconds)

        stmt = (
            select(OutboxEvent)
            .where(
                or_(
                    (OutboxEvent.status == "PENDING") & (OutboxEvent.next_attempt_at <= now),
                    (OutboxEvent.status == "PROCESSING")
                    & (OutboxEvent.locked_at != None)  # noqa: E711
                    & (OutboxEvent.locked_at <= stale_cutoff),
                )
            )
            .order_by(OutboxEvent.created_at)
            .limit(self.settings.outbox_batch_size)
        )

        # Use row-level SKIP LOCKED on PostgreSQL so concurrent replicas never contend
        dialect_name = session.bind.dialect.name if session.bind is not None else ""
        if dialect_name == "postgresql":
            stmt = stmt.with_for_update(skip_locked=True)

        rows = list((await session.scalars(stmt)).all())
        for row in rows:
            row.status = "PROCESSING"
            row.locked_by = self.publisher_id
            row.locked_at = now
        if rows:
            await session.commit()
        return rows

    async def publish_pending_batch(self) -> int:
        """Claim and publish one batch of pending outbox events. Returns published count."""
        if not self.producer.is_connected:
            return 0

        async with self.db.session_factory() as session:
            pending_total = int(
                (
                    await session.scalar(
                        select(func.count(OutboxEvent.id)).where(
                            OutboxEvent.status.in_(["PENDING", "PROCESSING"])
                        )
                    )
                )
                or 0
            )
            outbox_pending_gauge.set(pending_total)
            batch = await self._claim_batch(session)

        if not batch:
            return 0

        published_now = 0
        for item in batch:
            try:
                await self.producer.publish(
                    topic=item.topic,
                    payload=item.payload,
                    key=item.partition_key,
                )
            except Exception as exc:
                await self._mark_retry_or_dlq(item.id, exc)
                continue

            await self._mark_published(item.id, item.topic)
            published_now += 1
        return published_now

    async def _mark_published(self, outbox_id: object, topic: str) -> None:
        async with self.db.session_factory() as session:
            row = await session.scalar(select(OutboxEvent).where(OutboxEvent.id == outbox_id))
            if row is None:
                return
            row.status = "PUBLISHED"
            row.published_at = datetime.now(UTC)
            row.locked_by = None
            row.locked_at = None
            row.last_error = None
            await session.commit()
        self.published_count += 1
        outbox_events_published_total.labels(topic=topic).inc()

    async def _mark_retry_or_dlq(self, outbox_id: object, exc: Exception) -> None:
        async with self.db.session_factory() as session:
            row = await session.scalar(select(OutboxEvent).where(OutboxEvent.id == outbox_id))
            if row is None:
                return
            row.retry_count += 1
            row.locked_by = None
            row.locked_at = None
            row.last_error = f"{type(exc).__name__}: {exc}"

            if row.retry_count >= row.max_retries:
                row.status = "DEAD_LETTERED"
                topic = row.topic
                payload = row.payload
                partition_key = row.partition_key
                retry_count = row.retry_count
                await session.commit()

                self.failed_count += 1
                outbox_events_failed_total.labels(topic=topic, reason="retry_exhausted").inc()
                logger.error(
                    "Outbox event exhausted retries; routing to DLQ",
                    extra={
                        "extra_fields": {
                            "outbox_id": str(outbox_id),
                            "topic": topic,
                            "retry_count": retry_count,
                        }
                    },
                )
                if self.producer.is_connected:
                    try:
                        await self.producer.publish_dlq(
                            source_service=f"{SERVICE_NAME}:outbox",
                            source_topic=topic,
                            message_key=partition_key,
                            error_type=type(exc).__name__,
                            error_message=str(exc),
                            retry_count=retry_count,
                            original_payload=payload,
                        )
                    except Exception as dlq_exc:
                        logger.error(
                            "Failed to route dead-lettered outbox event to DLQ: %s", dlq_exc
                        )
            else:
                row.status = "PENDING"
                row.next_attempt_at = self._compute_next_attempt(row.retry_count)
                await session.commit()
                outbox_events_failed_total.labels(topic=row.topic, reason="transient_retry").inc()
                logger.warning(
                    "Outbox publish failed; scheduled retry",
                    extra={
                        "extra_fields": {
                            "outbox_id": str(outbox_id),
                            "topic": row.topic,
                            "retry_count": row.retry_count,
                            "next_attempt_at": row.next_attempt_at.isoformat(),
                        }
                    },
                )
