#!/usr/bin/env bash
set -euo pipefail

if [ ! -f .env ]; then
  cp .env.example .env
  echo "Created .env from .env.example"
fi

echo "Checking Docker daemon..."
docker info >/dev/null 2>&1 || { echo "Docker daemon is not running. Start Docker first."; exit 1; }

echo "Starting GridPulse full stack..."
docker compose up -d --build
echo "Services launched. Dashboard: http://localhost:5173 | API Docs: http://localhost:8000/docs | Grafana: http://localhost:3000 | Prometheus: http://localhost:9090"
