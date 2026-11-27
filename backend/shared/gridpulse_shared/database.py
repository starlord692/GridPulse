"""Async SQLAlchemy engine, session management, health checks, and deterministic seed data."""

import time
from collections.abc import AsyncGenerator
from decimal import Decimal
from typing import Any

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from gridpulse_shared.config import Settings
from gridpulse_shared.logging import get_logger
from gridpulse_shared.models import Base, Sensor, Substation, User
from gridpulse_shared.security import hash_password

logger = get_logger(__name__)


DEFAULT_SUBSTATIONS: list[dict[str, Any]] = [
    {
        "code": "SUB-NORTH-01",
        "name": "Northridge Distribution Hub",
        "region": "North Sector",
        "nominal_voltage_kv": Decimal("13.800"),
        "capacity_mva": Decimal("150.00"),
        "latitude": 42.8864,
        "longitude": -78.8784,
        "bays": ["Transformer T1", "Feeder Bay A1", "Bus Coupler B1"],
    },
    {
        "code": "SUB-EAST-02",
        "name": "Eastport Industrial Substation",
        "region": "East Corridor",
        "nominal_voltage_kv": Decimal("13.800"),
        "capacity_mva": Decimal("180.00"),
        "latitude": 42.3601,
        "longitude": -71.0589,
        "bays": ["Transformer T2", "Feeder Bay E1", "Capacitor Bank C1"],
    },
    {
        "code": "SUB-WEST-03",
        "name": "Westfield Renewable Interconnect",
        "region": "West Valley",
        "nominal_voltage_kv": Decimal("13.800"),
        "capacity_mva": Decimal("120.00"),
        "latitude": 42.1015,
        "longitude": -72.5898,
        "bays": ["Inverter Tie I1", "Transformer T3", "Feeder Bay W2"],
    },
    {
        "code": "SUB-SOUTH-04",
        "name": "Southgate Metro Switchyard",
        "region": "South Metro",
        "nominal_voltage_kv": Decimal("13.800"),
        "capacity_mva": Decimal("200.00"),
        "latitude": 41.7658,
        "longitude": -72.6734,
        "bays": ["Main Bus M1", "Transformer T4", "Feeder Bay S3"],
    },
    {
        "code": "SUB-CENTRAL-05",
        "name": "Central Dispatch Tie Station",
        "region": "Central Core",
        "nominal_voltage_kv": Decimal("13.800"),
        "capacity_mva": Decimal("220.00"),
        "latitude": 42.6526,
        "longitude": -73.7562,
        "bays": ["Core Tie CT1", "Transformer T5", "Reserve Bay R1"],
    },
]


class DatabaseManager:
    """Manages SQLAlchemy async engine and sessions with explicit timeouts."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        connect_args: dict[str, object] = {}
        if settings.database_url.startswith("postgresql+asyncpg"):
            connect_args["timeout"] = settings.db_connect_timeout_seconds

        engine_kwargs: dict[str, object] = {
            "pool_pre_ping": True,
            "echo": False,
        }
        if not settings.database_url.startswith("sqlite"):
            engine_kwargs["pool_size"] = settings.db_pool_size
            engine_kwargs["max_overflow"] = settings.db_max_overflow
            engine_kwargs["connect_args"] = connect_args

        self.engine: AsyncEngine = create_async_engine(settings.database_url, **engine_kwargs)
        self.session_factory = async_sessionmaker(
            bind=self.engine,
            class_=AsyncSession,
            expire_on_commit=False,
            autoflush=False,
        )

    async def get_session(self) -> AsyncGenerator[AsyncSession, None]:
        async with self.session_factory() as session:
            yield session

    async def check_health(self) -> tuple[bool, float, str | None]:
        start = time.perf_counter()
        try:
            async with self.session_factory() as session:
                await session.execute(text("SELECT 1"))
            latency_ms = round((time.perf_counter() - start) * 1000.0, 2)
            return True, latency_ms, None
        except Exception as exc:
            latency_ms = round((time.perf_counter() - start) * 1000.0, 2)
            return False, latency_ms, str(exc)

    async def ensure_tables_for_dev(self) -> None:
        """Create tables if running against a fresh dev/test database without Alembic."""
        async with self.engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)

    async def close(self) -> None:
        await self.engine.dispose()


async def seed_initial_data(session: AsyncSession, settings: Settings) -> None:
    """Idempotently seed 5 substations, 15 sensors, and optional demo user accounts."""
    if settings.enable_demo_seed:
        # Seed demo admin & operator users (never enabled with default passwords in production)
        existing_admin = await session.scalar(
            select(User).where(User.username == settings.demo_admin_username)
        )
        if existing_admin is None:
            session.add(
                User(
                    username=settings.demo_admin_username,
                    full_name="GridPulse Demo Administrator",
                    hashed_password=hash_password(settings.demo_admin_password),
                    role="admin",
                    is_active=True,
                )
            )

        existing_op = await session.scalar(
            select(User).where(User.username == settings.demo_operator_username)
        )
        if existing_op is None:
            session.add(
                User(
                    username=settings.demo_operator_username,
                    full_name="GridPulse Control Operator",
                    hashed_password=hash_password(settings.demo_operator_password),
                    role="operator",
                    is_active=True,
                )
            )

    # Seed substations and sensors
    for sub_def in DEFAULT_SUBSTATIONS:
        sub = await session.scalar(select(Substation).where(Substation.code == sub_def["code"]))
        if sub is None:
            sub = Substation(
                code=str(sub_def["code"]),
                name=str(sub_def["name"]),
                region=str(sub_def["region"]),
                nominal_voltage_kv=Decimal(str(sub_def["nominal_voltage_kv"])),
                capacity_mva=Decimal(str(sub_def["capacity_mva"])),
                latitude=float(str(sub_def["latitude"])),
                longitude=float(str(sub_def["longitude"])),
                status="ONLINE",
            )
            session.add(sub)
            await session.flush()

        bays: list[str] = list(sub_def["bays"])
        for idx, bay in enumerate(bays, start=1):
            sensor_code = f"{sub.code}-PMU-{idx:02d}"
            existing_sensor = await session.scalar(
                select(Sensor).where(Sensor.sensor_code == sensor_code)
            )
            if existing_sensor is None:
                sensor_type = "TRANSFORMER_MONITOR" if idx == 1 else "PMU_MULTISENSOR"
                session.add(
                    Sensor(
                        substation_id=sub.id,
                        sensor_code=sensor_code,
                        sensor_type=sensor_type,
                        bay_name=str(bay),
                        status="ACTIVE",
                    )
                )

    await session.commit()
    logger.info("Seeded initial substations, sensors, and demo accounts.")
