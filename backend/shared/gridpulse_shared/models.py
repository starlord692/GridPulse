"""SQLAlchemy 2.x relational database models for GridPulse."""

from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    Uuid,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


def utcnow() -> datetime:
    return datetime.now(UTC)


class Base(DeclarativeBase):
    """Base declarative class for all ORM models."""


class User(Base):
    __tablename__ = "users"

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    username: Mapped[str] = mapped_column(String(120), unique=True, nullable=False, index=True)
    full_name: Mapped[str] = mapped_column(String(160), nullable=False)
    hashed_password: Mapped[str] = mapped_column(String(255), nullable=False)
    role: Mapped[str] = mapped_column(String(32), nullable=False, default="operator")
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow, onupdate=utcnow
    )

    __table_args__ = (
        CheckConstraint("role IN ('admin', 'operator', 'viewer')", name="ck_users_role"),
    )


class Substation(Base):
    __tablename__ = "substations"

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    code: Mapped[str] = mapped_column(String(64), unique=True, nullable=False, index=True)
    name: Mapped[str] = mapped_column(String(160), nullable=False)
    region: Mapped[str] = mapped_column(String(120), nullable=False)
    nominal_voltage_kv: Mapped[Decimal] = mapped_column(
        Numeric(10, 3), nullable=False, default=Decimal("13.800")
    )
    capacity_mva: Mapped[Decimal] = mapped_column(
        Numeric(10, 2), nullable=False, default=Decimal("120.00")
    )
    latitude: Mapped[float | None] = mapped_column(Float, nullable=True)
    longitude: Mapped[float | None] = mapped_column(Float, nullable=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="ONLINE")
    last_telemetry_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow, onupdate=utcnow
    )

    sensors: Mapped[list["Sensor"]] = relationship(
        back_populates="substation", cascade="all, delete-orphan"
    )

    __table_args__ = (
        CheckConstraint(
            "status IN ('ONLINE', 'WARNING', 'CRITICAL', 'OFFLINE')",
            name="ck_substations_status",
        ),
    )


class Sensor(Base):
    __tablename__ = "sensors"

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    substation_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("substations.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    sensor_code: Mapped[str] = mapped_column(String(64), unique=True, nullable=False, index=True)
    sensor_type: Mapped[str] = mapped_column(String(64), nullable=False, default="PMU_MULTISENSOR")
    bay_name: Mapped[str] = mapped_column(String(120), nullable=False, default="Main Bus Bay 1")
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="ACTIVE")
    last_seen_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )

    substation: Mapped[Substation] = relationship(back_populates="sensors")

    __table_args__ = (
        CheckConstraint("status IN ('ACTIVE', 'DEGRADED', 'OFFLINE')", name="ck_sensors_status"),
    )


class TelemetryEvent(Base):
    """Idempotency ledger for Kafka telemetry events."""

    __tablename__ = "telemetry_events"

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    event_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), unique=True, nullable=False)
    correlation_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    substation_code: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    sensor_code: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    source_service: Mapped[str] = mapped_column(String(64), nullable=False)
    schema_version: Mapped[str] = mapped_column(String(16), nullable=False, default="1.0")
    kafka_topic: Mapped[str | None] = mapped_column(String(128), nullable=True)
    kafka_partition: Mapped[int | None] = mapped_column(Integer, nullable=True)
    kafka_offset: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    severity: Mapped[str] = mapped_column(String(32), nullable=False, default="NORMAL")
    event_timestamp: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, index=True
    )
    processed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )
    raw_metadata: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)

    reading: Mapped["TelemetryReading | None"] = relationship(
        back_populates="event", uselist=False, cascade="all, delete-orphan"
    )

    __table_args__ = (
        UniqueConstraint("event_id", name="uq_telemetry_events_event_id"),
        CheckConstraint(
            "severity IN ('NORMAL', 'WARNING', 'CRITICAL')", name="ck_telemetry_events_severity"
        ),
        Index("ix_telemetry_events_substation_ts", "substation_code", "event_timestamp"),
    )


class TelemetryReading(Base):
    """Normalized physical measurements associated with a unique TelemetryEvent."""

    __tablename__ = "telemetry_readings"

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    telemetry_event_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("telemetry_events.id", ondelete="CASCADE"),
        nullable=False,
        unique=True,
    )
    substation_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("substations.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    sensor_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("sensors.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    voltage_kv: Mapped[Decimal] = mapped_column(Numeric(10, 4), nullable=False)
    current_a: Mapped[Decimal] = mapped_column(Numeric(12, 4), nullable=False)
    frequency_hz: Mapped[Decimal] = mapped_column(Numeric(8, 4), nullable=False)
    active_power_mw: Mapped[Decimal] = mapped_column(Numeric(12, 4), nullable=False)
    reactive_power_mvar: Mapped[Decimal] = mapped_column(Numeric(12, 4), nullable=False)
    power_factor: Mapped[Decimal] = mapped_column(Numeric(6, 4), nullable=False)
    temperature_c: Mapped[Decimal] = mapped_column(Numeric(8, 3), nullable=False)
    anomaly_score: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    severity: Mapped[str] = mapped_column(String(32), nullable=False, default="NORMAL")
    recorded_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, index=True
    )

    event: Mapped[TelemetryEvent] = relationship(back_populates="reading")

    __table_args__ = (
        CheckConstraint("power_factor >= 0 AND power_factor <= 1", name="ck_reading_pf_range"),
        Index("ix_telemetry_readings_sub_time", "substation_id", "recorded_at"),
        Index("ix_telemetry_readings_sensor_time", "sensor_id", "recorded_at"),
    )


class Alert(Base):
    __tablename__ = "alerts"

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    dedup_key: Mapped[str] = mapped_column(String(160), unique=True, nullable=False)
    event_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), nullable=False, index=True)
    substation_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("substations.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    sensor_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("sensors.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    severity: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    category: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="OPEN", index=True)
    title: Mapped[str] = mapped_column(String(200), nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=False)
    metric_name: Mapped[str] = mapped_column(String(64), nullable=False)
    observed_value: Mapped[float] = mapped_column(Float, nullable=False)
    threshold_value: Mapped[float] = mapped_column(Float, nullable=False)
    triggered_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow, index=True
    )
    acknowledged_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    acknowledged_by: Mapped[str | None] = mapped_column(String(120), nullable=True)
    resolved_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    resolved_by: Mapped[str | None] = mapped_column(String(120), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )

    history: Mapped[list["AlertEvent"]] = relationship(
        back_populates="alert", cascade="all, delete-orphan"
    )

    __table_args__ = (
        UniqueConstraint("dedup_key", name="uq_alerts_dedup_key"),
        CheckConstraint("status IN ('OPEN', 'ACKNOWLEDGED', 'RESOLVED')", name="ck_alerts_status"),
        CheckConstraint("severity IN ('WARNING', 'CRITICAL')", name="ck_alerts_severity"),
    )


class AlertEvent(Base):
    """Immutable lifecycle audit trail for each alert state transition."""

    __tablename__ = "alert_events"

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    alert_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("alerts.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    previous_status: Mapped[str | None] = mapped_column(String(32), nullable=True)
    new_status: Mapped[str] = mapped_column(String(32), nullable=False)
    actor: Mapped[str] = mapped_column(String(120), nullable=False)
    note: Mapped[str | None] = mapped_column(Text, nullable=True)
    occurred_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow, index=True
    )

    alert: Mapped[Alert] = relationship(back_populates="history")


class SimulationSession(Base):
    __tablename__ = "simulation_sessions"

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    scenario: Mapped[str] = mapped_column(String(64), nullable=False)
    interval_seconds: Mapped[float] = mapped_column(Float, nullable=False, default=2.0)
    random_seed: Mapped[int] = mapped_column(Integer, nullable=False, default=42)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="RUNNING")
    started_by: Mapped[str] = mapped_column(String(120), nullable=False, default="system")
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )
    stopped_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    events_emitted: Mapped[int] = mapped_column(Integer, nullable=False, default=0)


class AuditLog(Base):
    __tablename__ = "audit_logs"

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    actor_username: Mapped[str] = mapped_column(String(120), nullable=False, index=True)
    actor_role: Mapped[str] = mapped_column(String(32), nullable=False)
    action: Mapped[str] = mapped_column(String(120), nullable=False, index=True)
    resource_type: Mapped[str] = mapped_column(String(64), nullable=False)
    resource_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    detail: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)
    ip_address: Mapped[str | None] = mapped_column(String(64), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow, index=True
    )


class OutboxEvent(Base):
    """Transactional outbox record persisted atomically with telemetry writes."""

    __tablename__ = "outbox_events"

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    aggregate_type: Mapped[str] = mapped_column(String(64), nullable=False)
    aggregate_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), nullable=False, index=True)
    topic: Mapped[str] = mapped_column(String(128), nullable=False)
    partition_key: Mapped[str] = mapped_column(String(128), nullable=False)
    event_type: Mapped[str] = mapped_column(String(64), nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="PENDING")
    retry_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    max_retries: Mapped[int] = mapped_column(Integer, nullable=False, default=5)
    locked_by: Mapped[str | None] = mapped_column(String(128), nullable=True)
    locked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    next_attempt_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utcnow
    )

    __table_args__ = (
        UniqueConstraint(
            "aggregate_id",
            "topic",
            "event_type",
            name="uq_outbox_aggregate_topic_type",
        ),
        CheckConstraint(
            "status IN ('PENDING', 'PROCESSING', 'PUBLISHED', 'DEAD_LETTERED')",
            name="ck_outbox_status",
        ),
        Index("ix_outbox_poll", "status", "next_attempt_at"),
    )
