"""Locust load-testing script for GridPulse API Gateway and Simulator throughput.

Usage:
  locust -f scripts/locustfile.py --host http://localhost:8000 \\
    --users 25 --spawn-rate 5 --run-time 60s --headless
"""

import os

from locust import HttpUser, between, task


class GridOperatorUser(HttpUser):
    """Simulates concurrent operators polling dashboards, telemetry, and alerts."""

    wait_time = between(0.5, 2.0)
    token: str = ""

    def on_start(self) -> None:
        username = os.getenv("DEMO_OPERATOR_USERNAME", "operator@gridpulse.local")
        password = os.getenv("DEMO_OPERATOR_PASSWORD", "ChangeMeOperator!2026")
        resp = self.client.post(
            "/api/v1/auth/login",
            json={"username": username, "password": password},
            name="/api/v1/auth/login",
        )
        if resp.status_code == 200:
            self.token = resp.json().get("access_token", "")

    @property
    def auth_headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.token}"} if self.token else {}

    @task(4)
    def get_overview(self) -> None:
        self.client.get("/api/v1/overview", headers=self.auth_headers, name="/api/v1/overview")

    @task(3)
    def get_telemetry(self) -> None:
        self.client.get(
            "/api/v1/telemetry?limit=100",
            headers=self.auth_headers,
            name="/api/v1/telemetry",
        )

    @task(2)
    def get_substations(self) -> None:
        self.client.get(
            "/api/v1/substations", headers=self.auth_headers, name="/api/v1/substations"
        )

    @task(2)
    def get_alerts(self) -> None:
        self.client.get("/api/v1/alerts?limit=50", headers=self.auth_headers, name="/api/v1/alerts")

    @task(1)
    def get_observability(self) -> None:
        self.client.get(
            "/api/v1/observability", headers=self.auth_headers, name="/api/v1/observability"
        )
