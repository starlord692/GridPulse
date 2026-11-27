"""Verify live Docker Compose stack: /ready probes, WebSocket, Prometheus, Grafana, and DB."""

import asyncio
import json
import os
import sys

import httpx
import websockets
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine


async def main() -> int:
    gw = os.getenv("API_GATEWAY_URL", "http://localhost:18000")
    ws_base = gw.replace("http://", "ws://").replace("https://", "wss://")
    db_url = os.getenv(
        "DATABASE_URL",
        "postgresql+asyncpg://gridpulse_app:change_me_local_dev_only@localhost:5432/gridpulse",
    )

    async with httpx.AsyncClient(timeout=5.0) as client:
        print("=== 1. Service Readiness Probes ===")
        for name, url in [
            ("api-gateway", f"{gw}/ready"),
            ("telemetry-ingestion", "http://localhost:8001/ready"),
            ("telemetry-processor", "http://localhost:8002/ready"),
            ("alert-service", "http://localhost:8003/ready"),
            ("grid-connector-service", "http://localhost:8004/ready"),
            ("simulator", "http://localhost:8005/ready"),
            ("frontend", "http://localhost:5173/"),
        ]:
            resp = await client.get(url)
            print(f"  {name}: HTTP {resp.status_code}")
            if resp.status_code != 200:
                print(f"    ERROR: {resp.text}")
                return 1

        print("\n=== 2. Prometheus Targets ===")
        prom_resp = await client.get("http://localhost:9090/api/v1/targets")
        targets = prom_resp.json().get("data", {}).get("activeTargets", [])
        for t in targets:
            print(
                f"  job={t.get('labels', {}).get('job')} health={t.get('health')} "
                f"url={t.get('scrapeUrl')}"
            )

        print("\n=== 3. Grafana Health & Provisioned Dashboards ===")
        graf_health = await client.get("http://localhost:3000/api/health")
        print(f"  grafana /api/health: HTTP {graf_health.status_code} {graf_health.json()}")
        graf_dash = await client.get(
            "http://localhost:3000/api/search",
            auth=("admin", os.getenv("GRAFANA_ADMIN_PASSWORD", "change_me_grafana")),
        )
        dashboards = graf_dash.json() if graf_dash.status_code == 200 else []
        titles = [d.get("title") for d in dashboards]
        print(f"  grafana provisioned dashboards ({len(dashboards)}): {titles}")

        print("\n=== 4. Live Auth + WebSocket Telemetry Stream ===")
        login_resp = await client.post(
            f"{gw}/api/v1/auth/login",
            json={
                "username": os.getenv("DEMO_OPERATOR_USERNAME", "operator@gridpulse.local"),
                "password": os.getenv("DEMO_OPERATOR_PASSWORD", "ChangeMeOperator!2026"),
            },
        )
        token = login_resp.json()["access_token"]
        ws_url = f"{ws_base}/ws/telemetry?token={token}"
        async with websockets.connect(ws_url) as ws:
            hello = json.loads(await asyncio.wait_for(ws.recv(), timeout=5.0))
            print(f"  ws handshake: {hello.get('type')}")
            live_frame = json.loads(await asyncio.wait_for(ws.recv(), timeout=8.0))
            print(
                f"  ws live frame: type={live_frame.get('type')} "
                f"substation={live_frame.get('data', {}).get('substation_code')} "
                f"severity={live_frame.get('data', {}).get('severity')}"
            )

    print("\n=== 5. PostgreSQL Persisted Counts ===")
    engine = create_async_engine(db_url)
    async with engine.connect() as conn:
        for table in ("telemetry_events", "telemetry_readings", "outbox_events", "alerts"):
            cnt = await conn.scalar(text(f"SELECT count(*) FROM {table}"))  # noqa: S608
            print(f"  {table}: {cnt}")
        outbox_pub = await conn.scalar(
            text("SELECT count(*) FROM outbox_events WHERE status = 'PUBLISHED'")
        )
        print(f"  outbox_events (PUBLISHED): {outbox_pub}")
    await engine.dispose()
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
