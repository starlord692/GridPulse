"""Pydantic v2 domain, event, and API schemas shared across GridPulse services."""

from datetime import UTC, datetime
from enum import StrEnum
from typing import Any
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator


class SeverityLevel(StrEnum):
    NORMAL = "NORMAL"
    WARNING = "WARNING"
    CRITICAL = "CRITICAL"


class AlertStatus(StrEnum):
    OPEN = "OPEN"
    ACKNOWLEDGED = "ACKNOWLEDGED"
    RESOLVED = "RESOLVED"


class AlertCategory(StrEnum):
    VOLTAGE_ANOMALY = "VOLTAGE_ANOMALY"
    FREQUENCY_ANOMALY = "FREQUENCY_ANOMALY"
    THERMAL_OVERLOAD = "THERMAL_OVERLOAD"
    POWER_FACTOR_DEGRADATION = "POWER_FACTOR_DEGRADATION"
    MULTI_FACTOR_ANOMALY = "MULTI_FACTOR_ANOMALY"


class SubstationStatus(StrEnum):
    ONLINE = "ONLINE"
    WARNING = "WARNING"
    CRITICAL = "CRITICAL"
    OFFLINE = "OFFLINE"


class SensorStatus(StrEnum):
    ACTIVE = "ACTIVE"
    DEGRADED = "DEGRADED"
    OFFLINE = "OFFLINE"


class UserRole(StrEnum):
    ADMIN = "admin"
    OPERATOR = "operator"
    VIEWER = "viewer"


class SimulationScenario(StrEnum):
    NORMAL = "normal"
    VOLTAGE_SAG = "voltage_sag"
    VOLTAGE_SWELL = "voltage_swell"
    FREQUENCY_DRIFT = "frequency_drift"
    THERMAL_OVERLOAD = "thermal_overload"
    CASCADING_WARNING = "cascading_warning"


class TelemetryMeasurements(BaseModel):
    """Physical electrical grid telemetry measurements (simulated values)."""

    model_config = ConfigDict(extra="forbid")

    voltage_kv: float = Field(..., ge=0.0, le=1000.0, description="Line-to-line bus voltage in kV")
    current_a: float = Field(..., ge=0.0, le=50000.0, description="Phase current in Amperes")
    frequency_hz: float = Field(..., ge=40.0, le=75.0, description="Grid frequency in Hertz")
    active_power_mw: float = Field(..., ge=-5000.0, le=5000.0, description="Active power in MW")
    reactive_power_mvar: float = Field(
        ..., ge=-5000.0, le=5000.0, description="Reactive power in MVAr"
    )
    power_factor: float = Field(..., ge=0.0, le=1.0, description="Power factor ratio [0, 1]")
    temperature_c: float = Field(
        ..., ge=-50.0, le=300.0, description="Transformer/equipment temperature in Celsius"
    )


class TelemetryEventSchema(BaseModel):
    """Raw telemetry event published by the Grid Sensor Simulator to Kafka."""

    model_config = ConfigDict(extra="forbid")

    event_id: UUID = Field(default_factory=uuid4)
    correlation_id: str = Field(default_factory=lambda: str(uuid4()))
    schema_version: str = Field(default="1.0")
    source_service: str = Field(default="grid-sensor-simulator")
    simulated: bool = Field(default=True, description="Must remain true for simulated telemetry")
    substation_code: str = Field(..., min_length=2, max_length=64)
    sensor_code: str = Field(..., min_length=2, max_length=64)
    sensor_type: str = Field(default="PMU_MULTISENSOR", min_length=2, max_length=64)
    timestamp: datetime = Field(default_factory=lambda: datetime.now(UTC))
    scenario: SimulationScenario = Field(default=SimulationScenario.NORMAL)
    measurements: TelemetryMeasurements
    metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("simulated")
    @classmethod
    def ensure_simulated_flag(cls, value: bool) -> bool:
        if not value:
            raise ValueError("GridPulse only processes explicitly marked simulated telemetry.")
        return value


class ValidatedTelemetryEvent(TelemetryEventSchema):
    """Telemetry event validated by the Ingestion Service."""

    ingested_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    ingestion_node: str = Field(default="telemetry-ingestion")


class AnomalyFinding(BaseModel):
    """Explainable deterministic anomaly rule trigger."""

    metric: str
    category: AlertCategory
    severity: SeverityLevel
    observed_value: float
    threshold_value: float
    message: str


class ProcessedTelemetryEvent(ValidatedTelemetryEvent):
    """Enriched telemetry event after anomaly detection and persistence."""

    processed_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    severity: SeverityLevel = Field(default=SeverityLevel.NORMAL)
    anomaly_score: float = Field(default=0.0, ge=0.0, le=1.0)
    findings: list[AnomalyFinding] = Field(default_factory=list)


class AlertEventPayload(BaseModel):
    """Alert trigger event published to grid.alerts when abnormal telemetry is detected."""

    model_config = ConfigDict(extra="forbid")

    alert_event_id: UUID = Field(default_factory=uuid4)
    event_id: UUID
    correlation_id: str
    dedup_key: str = Field(..., min_length=3, max_length=160)
    substation_code: str
    sensor_code: str
    severity: SeverityLevel
    category: AlertCategory
    title: str
    description: str
    metric_name: str
    observed_value: float
    threshold_value: float
    triggered_at: datetime = Field(default_factory=lambda: datetime.now(UTC))


class DLQEnvelope(BaseModel):
    """Dead-letter queue wrapper preserving original payload and failure diagnostics."""

    model_config = ConfigDict(extra="allow")

    dlq_id: UUID = Field(default_factory=uuid4)
    failed_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    source_service: str
    source_topic: str
    partition: int | None = None
    offset: int | None = None
    message_key: str | None = None
    error_type: str
    error_message: str
    retry_count: int = 0
    original_payload: Any


class DependencyStatus(BaseModel):
    name: str
    healthy: bool
    latency_ms: float | None = None
    detail: str | None = None


class HealthResponse(BaseModel):
    status: str
    service: str
    version: str = "1.0.0"
    timestamp: datetime = Field(default_factory=lambda: datetime.now(UTC))
    dependencies: list[DependencyStatus] = Field(default_factory=list)
