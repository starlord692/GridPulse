"""Centralized environment-driven configuration for all GridPulse services."""

from functools import lru_cache

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings loaded from environment variables."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    service_name: str = Field(default="gridpulse-service")
    environment: str = Field(default="development")
    log_level: str = Field(default="INFO")
    log_format: str = Field(default="json")
    simulation_mode_banner: str = Field(
        default="SIMULATED ELECTRICAL GRID TELEMETRY - DEMONSTRATION ONLY"
    )

    # PostgreSQL
    database_url: str = Field(
        default="postgresql+asyncpg://gridpulse_app:change_me_local_dev_only@localhost:5432/gridpulse"
    )
    database_url_sync: str = Field(
        default="postgresql+psycopg://gridpulse_app:change_me_local_dev_only@localhost:5432/gridpulse"
    )
    db_pool_size: int = Field(default=10, ge=1, le=100)
    db_max_overflow: int = Field(default=10, ge=0, le=100)
    db_connect_timeout_seconds: float = Field(default=5.0, gt=0)

    # Redis
    redis_url: str = Field(default="redis://localhost:6379/0")
    redis_pubsub_channel: str = Field(default="gridpulse:ws:events")
    redis_socket_timeout_seconds: float = Field(default=2.0, gt=0)

    # Apache Kafka
    kafka_bootstrap_servers: str = Field(default="localhost:9092")
    kafka_client_id: str = Field(default="gridpulse")
    kafka_topic_raw: str = Field(default="grid.telemetry.raw")
    kafka_topic_validated: str = Field(default="grid.telemetry.validated")
    kafka_topic_processed: str = Field(default="grid.telemetry.processed")
    kafka_topic_alerts: str = Field(default="grid.alerts")
    kafka_topic_dlq: str = Field(default="grid.telemetry.dlq")
    kafka_request_timeout_ms: int = Field(default=5000, ge=500)
    kafka_max_retries: int = Field(default=3, ge=0, le=10)
    kafka_retry_base_delay_ms: int = Field(default=200, ge=10)

    # Security / Auth
    jwt_secret_key: str = Field(default="dev-only-insecure-secret-key-change-in-production-32b")
    jwt_algorithm: str = Field(default="HS256")
    jwt_access_token_expire_minutes: int = Field(default=60, ge=5, le=1440)
    cors_origins: str = Field(default="http://localhost:5173,http://localhost:3000")
    rate_limit_requests_per_minute: int = Field(default=120, ge=10)

    # Demo Seed Credentials (local simulation setup only)
    enable_demo_seed: bool = Field(default=True)
    demo_admin_username: str = Field(default="admin@gridpulse.local")
    demo_admin_password: str = Field(default="ChangeMeAdmin!2026")
    demo_operator_username: str = Field(default="operator@gridpulse.local")
    demo_operator_password: str = Field(default="ChangeMeOperator!2026")

    # Outbox publisher configuration
    outbox_poll_interval_seconds: float = Field(default=0.25, ge=0.05, le=10.0)
    outbox_batch_size: int = Field(default=50, ge=1, le=500)
    outbox_max_retries: int = Field(default=5, ge=1, le=20)
    outbox_lease_seconds: int = Field(default=30, ge=5, le=300)

    # Service-to-service URLs
    alert_service_url: str = Field(default="http://localhost:8003")
    simulator_service_url: str = Field(default="http://localhost:8005")
    ingestion_service_url: str = Field(default="http://localhost:8001")
    processor_service_url: str = Field(default="http://localhost:8002")
    grid_connector_service_url: str = Field(default="http://localhost:8004")

    # MQTT Broker (Eclipse Mosquitto)
    mqtt_broker_host: str = Field(default="localhost")
    mqtt_broker_port: int = Field(default=1883, ge=1, le=65535)
    mqtt_username: str = Field(default="gridpulse_mqtt")
    mqtt_password: str = Field(default="change_me_mqtt_local")
    mqtt_qos: int = Field(default=1, ge=0, le=2)

    # Service Ports
    api_gateway_port: int = Field(default=8000)
    telemetry_ingestion_port: int = Field(default=8001)
    telemetry_processor_port: int = Field(default=8002)
    alert_service_port: int = Field(default=8003)
    grid_connector_port: int = Field(default=8004)
    simulator_port: int = Field(default=8005)

    @field_validator(
        "api_gateway_port",
        "telemetry_ingestion_port",
        "telemetry_processor_port",
        "alert_service_port",
        "grid_connector_port",
        "simulator_port",
        "mqtt_broker_port",
        mode="before",
    )
    @classmethod
    def parse_k8s_service_port(cls, value: object) -> object:
        """Handle Kubernetes auto-injected <SERVICE>_PORT='tcp://ip:port' env vars safely."""
        if isinstance(value, str) and value.startswith("tcp://") and ":" in value:
            return int(value.rsplit(":", 1)[-1])
        return value

    # Simulator defaults
    simulator_auto_start: bool = Field(default=True)
    simulator_interval_seconds: float = Field(default=2.0, ge=0.2, le=60.0)
    simulator_random_seed: int = Field(default=42)
    simulator_default_scenario: str = Field(default="normal")
    simulator_transport_mode: str = Field(default="kafka")

    # Anomaly detection thresholds (Simulation rules, NOT real SCADA protection settings)
    grid_nominal_voltage_kv: float = Field(default=13.8, gt=0)
    grid_voltage_warning_pct: float = Field(default=5.0, gt=0)
    grid_voltage_critical_pct: float = Field(default=10.0, gt=0)
    grid_nominal_frequency_hz: float = Field(default=60.0, gt=0)
    grid_frequency_warning_hz: float = Field(default=0.3, gt=0)
    grid_frequency_critical_hz: float = Field(default=0.6, gt=0)
    grid_temp_warning_c: float = Field(default=75.0)
    grid_temp_critical_c: float = Field(default=90.0)
    grid_power_factor_warning: float = Field(default=0.88, gt=0, le=1.0)
    grid_power_factor_critical: float = Field(default=0.82, gt=0, le=1.0)

    @model_validator(mode="after")
    def validate_non_dev_secrets(self) -> "Settings":
        """Prevent accidental startup in production/staging with default dev secrets."""
        env = self.environment.lower()
        if env in ("production", "prod", "staging"):
            if (
                "dev-only-insecure" in self.jwt_secret_key
                or "replace-with" in self.jwt_secret_key
                or len(self.jwt_secret_key) < 32
            ):
                raise ValueError(
                    "JWT_SECRET_KEY must be overridden with a >=32 char secret in "
                    "non-dev environments"
                )
            if self.enable_demo_seed and (
                self.demo_admin_password == "ChangeMeAdmin!2026"
                or self.demo_operator_password == "ChangeMeOperator!2026"
            ):
                raise ValueError(
                    "Default demo passwords cannot be seeded in production/staging environments"
                )
        return self

    @property
    def cors_origins_list(self) -> list[str]:
        """Parse comma-separated CORS origins."""
        return [origin.strip() for origin in self.cors_origins.split(",") if origin.strip()]


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached singleton Settings instance."""
    return Settings()
