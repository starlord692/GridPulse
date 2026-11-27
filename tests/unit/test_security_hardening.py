import sys
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select
from starlette.websockets import WebSocketDisconnect

GATEWAY_PATH = str(Path(__file__).resolve().parents[2] / "backend" / "api-gateway")
if GATEWAY_PATH not in sys.path:
    sys.path.insert(0, GATEWAY_PATH)

from app.deps import gateway_state  # noqa: E402
from app.main import app  # noqa: E402
from gridpulse_shared.config import Settings  # noqa: E402
from gridpulse_shared.database import DatabaseManager, seed_initial_data  # noqa: E402
from gridpulse_shared.models import User  # noqa: E402


@pytest.mark.unit
def test_production_rejects_insecure_default_secrets() -> None:
    with pytest.raises(ValueError, match="JWT_SECRET_KEY"):
        Settings(environment="production")

    with pytest.raises(ValueError, match="demo passwords"):
        Settings(
            environment="production",
            jwt_secret_key="a-very-strong-production-random-secret-key-64-chars-long!",
            enable_demo_seed=True,
        )

    ok = Settings(
        environment="production",
        jwt_secret_key="a-very-strong-production-random-secret-key-64-chars-long!",
        enable_demo_seed=False,
    )
    assert ok.environment == "production"


@pytest.mark.unit
async def test_websocket_rejects_inactive_and_unauthenticated_users(tmp_path: Path) -> None:
    db_file = tmp_path / "ws_sec.sqlite"
    test_settings = Settings(
        database_url=f"sqlite+aiosqlite:///{db_file.as_posix()}",
        database_url_sync=f"sqlite:///{db_file.as_posix()}",
        jwt_secret_key="ws-security-test-secret-key-32bytes",
        redis_url="redis://127.0.0.1:6399/0",
    )
    gateway_state.settings = test_settings
    gateway_state.db = DatabaseManager(test_settings)
    await gateway_state.db.ensure_tables_for_dev()
    async with gateway_state.db.session_factory() as session:
        await seed_initial_data(session, test_settings)

    with TestClient(app) as client:
        # 1. Missing token -> rejected
        with pytest.raises(WebSocketDisconnect):
            with client.websocket_connect("/ws/telemetry"):
                pass

        # 2. Valid active user -> accepted and receives handshake
        login = client.post(
            "/api/v1/auth/login",
            json={
                "username": test_settings.demo_operator_username,
                "password": test_settings.demo_operator_password,
            },
        )
        token = login.json()["access_token"]
        with client.websocket_connect(f"/ws/telemetry?token={token}") as ws:
            msg = ws.receive_json()
            assert msg["type"] == "system.connected"

        # 3. Deactivate user in DB -> WebSocket must reject existing JWT
        async def _deactivate() -> None:
            async with gateway_state.db.session_factory() as session:
                user = await session.scalar(
                    select(User).where(User.username == test_settings.demo_operator_username)
                )
                assert user is not None
                user.is_active = False
                await session.commit()

        await _deactivate()
        with pytest.raises(WebSocketDisconnect):
            with client.websocket_connect(f"/ws/telemetry?token={token}"):
                pass

    await gateway_state.db.close()
