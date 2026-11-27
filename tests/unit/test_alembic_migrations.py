from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, inspect


@pytest.mark.unit
def test_alembic_migrations_build_full_schema_from_empty_db(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_file = tmp_path / "alembic_verify.sqlite"
    sync_url = f"sqlite:///{db_file.as_posix()}"
    monkeypatch.setenv("DATABASE_URL_SYNC", sync_url)

    from gridpulse_shared.config import get_settings

    get_settings.cache_clear()
    try:
        alembic_dir = Path(__file__).resolve().parents[2] / "backend" / "shared"
        cfg = Config(str(alembic_dir / "alembic.ini"))
        cfg.set_main_option("script_location", str(alembic_dir / "alembic"))
        command.upgrade(cfg, "head")

        engine = create_engine(sync_url)
        tables = set(inspect(engine).get_table_names())
        engine.dispose()

        expected = {
            "alembic_version",
            "users",
            "substations",
            "sensors",
            "telemetry_events",
            "telemetry_readings",
            "alerts",
            "alert_events",
            "simulation_sessions",
            "audit_logs",
            "outbox_events",
        }
        assert expected.issubset(tables)
    finally:
        get_settings.cache_clear()
