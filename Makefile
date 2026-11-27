.PHONY: help setup lint typecheck test test-unit test-contract test-integration build up down logs clean

PYTHON := .venv/Scripts/python.exe
ifeq ($(shell uname 2>/dev/null),Linux)
	PYTHON := .venv/bin/python
endif

help:
	@echo "GridPulse Engineering Makefile"
	@echo "  make setup            - Install backend and frontend dependencies"
	@echo "  make lint             - Run ruff lint and format checks"
	@echo "  make typecheck        - Run mypy static type checks"
	@echo "  make test-unit        - Run unit and contract tests"
	@echo "  make test-integration - Run integration and e2e tests (requires Docker infra)"
	@echo "  make up               - Start full stack via Docker Compose"
	@echo "  make down             - Stop Docker Compose stack"
	@echo "  make frontend-build   - Typecheck and build React dashboard"

setup:
	uv pip install -r backend/requirements/dev.txt
	cd frontend && npm ci

lint:
	$(PYTHON) -m ruff check backend simulator tests scripts
	$(PYTHON) -m ruff format --check backend simulator tests scripts

typecheck:
	$(PYTHON) -m mypy backend/shared simulator
	MYPYPATH=backend/shared $(PYTHON) -m mypy backend/api-gateway
	MYPYPATH=backend/shared $(PYTHON) -m mypy backend/telemetry-ingestion
	MYPYPATH=backend/shared $(PYTHON) -m mypy backend/telemetry-processor
	MYPYPATH=backend/shared $(PYTHON) -m mypy backend/alert-service

test-unit:
	$(PYTHON) -m pytest tests/unit tests/contract -v

test-integration:
	$(PYTHON) -m pytest tests/integration tests/end-to-end -v

frontend-build:
	cd frontend && npm run lint && npm run build

up:
	docker compose up -d --build

down:
	docker compose down

logs:
	docker compose logs -f --tail=100

clean:
	docker compose down -v
