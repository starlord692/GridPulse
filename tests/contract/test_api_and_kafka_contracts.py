import sys
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

GATEWAY_PATH = str(Path(__file__).resolve().parents[2] / "backend" / "api-gateway")
if GATEWAY_PATH not in sys.path:
    sys.path.insert(0, GATEWAY_PATH)

from app.deps import gateway_state  # noqa: E402
from app.main import app  # noqa: E402
from gridpulse_shared.config import Settings  # noqa: E402
from gridpulse_shared.database import DatabaseManager, seed_initial_data  # noqa: E402


@pytest.fixture
async def api_client(tmp_path: Path):
    db_file = tmp_path / "gateway_contract.sqlite"
    test_settings = Settings(
        database_url=f"sqlite+aiosqlite:///{db_file.as_posix()}",
        database_url_sync=f"sqlite:///{db_file.as_posix()}",
        jwt_secret_key="contract-test-jwt-secret-key-32bytes",
        # Intentionally closed port to verify graceful Redis outage
        redis_url="redis://127.0.0.1:6399/0",
    )
    gateway_state.settings = test_settings
    gateway_state.db = DatabaseManager(test_settings)
    await gateway_state.db.ensure_tables_for_dev()
    async with gateway_state.db.session_factory() as session:
        await seed_initial_data(session, test_settings)

    with TestClient(app) as client:
        yield client, test_settings

    await gateway_state.db.close()


@pytest.mark.contract
def test_api_gateway_auth_rbac_and_substations_contract(api_client) -> None:
    client, settings = api_client

    # Health check always returns 200
    health = client.get("/health")
    assert health.status_code == 200
    assert health.json()["status"] == "ok"

    # Unauthenticated access to protected endpoints returns 401
    assert client.get("/api/v1/substations").status_code == 401

    # Login as operator
    login_resp = client.post(
        "/api/v1/auth/login",
        json={
            "username": settings.demo_operator_username,
            "password": settings.demo_operator_password,
        },
    )
    assert login_resp.status_code == 200
    op_token = login_resp.json()["access_token"]
    op_headers = {"Authorization": f"Bearer {op_token}"}

    # Operator can read overview, substations, sensors, telemetry, alerts
    assert client.get("/api/v1/overview", headers=op_headers).status_code == 200
    subs = client.get("/api/v1/substations", headers=op_headers)
    assert subs.status_code == 200
    assert len(subs.json()) == 5

    sensors = client.get("/api/v1/sensors", headers=op_headers)
    assert sensors.status_code == 200
    assert len(sensors.json()) == 15

    # Operator cannot create new substations (admin only -> 403)
    forbidden = client.post(
        "/api/v1/substations",
        headers=op_headers,
        json={"code": "SUB-TEST-99", "name": "Test Sub", "region": "North"},
    )
    assert forbidden.status_code == 403

    # Admin can create substation and view audit logs
    admin_login = client.post(
        "/api/v1/auth/login",
        json={
            "username": settings.demo_admin_username,
            "password": settings.demo_admin_password,
        },
    )
    admin_headers = {"Authorization": f"Bearer {admin_login.json()['access_token']}"}
    created = client.post(
        "/api/v1/substations",
        headers=admin_headers,
        json={"code": "SUB-TEST-99", "name": "Test Sub", "region": "North"},
    )
    assert created.status_code == 201
    audit = client.get("/api/v1/audit-logs", headers=admin_headers)
    assert audit.status_code == 200
    assert any(entry["action"] == "SUBSTATION_CREATED" for entry in audit.json())
