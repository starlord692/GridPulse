"""Structured JSON logging with correlation and event context propagation."""

import json
import logging
import sys
from contextvars import ContextVar
from datetime import UTC, datetime
from typing import Any

correlation_id_ctx: ContextVar[str | None] = ContextVar("correlation_id", default=None)
event_id_ctx: ContextVar[str | None] = ContextVar("event_id", default=None)


class JsonLogFormatter(logging.Formatter):
    """Formats log records as single-line JSON with contextual IDs."""

    def __init__(self, service_name: str) -> None:
        super().__init__()
        self.service_name = service_name

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.now(UTC).isoformat(),
            "level": record.levelname,
            "service": self.service_name,
            "logger": record.name,
            "message": record.getMessage(),
        }

        corr_id = getattr(record, "correlation_id", None) or correlation_id_ctx.get()
        evt_id = getattr(record, "event_id", None) or event_id_ctx.get()
        if corr_id:
            payload["correlation_id"] = corr_id
        if evt_id:
            payload["event_id"] = evt_id

        extra_fields = getattr(record, "extra_fields", None)
        if isinstance(extra_fields, dict):
            payload.update(extra_fields)

        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)

        return json.dumps(payload, default=str)


def configure_logging(service_name: str, level: str = "INFO", log_format: str = "json") -> None:
    """Configure root logger for structured output."""
    root = logging.getLogger()
    root.handlers.clear()
    root.setLevel(getattr(logging, level.upper(), logging.INFO))

    handler = logging.StreamHandler(sys.stdout)
    if log_format.lower() == "json":
        handler.setFormatter(JsonLogFormatter(service_name=service_name))
    else:
        handler.setFormatter(
            logging.Formatter(
                f"%(asctime)s | %(levelname)s | {service_name} | %(name)s | %(message)s"
            )
        )
    root.addHandler(handler)

    # Reduce noisy third-party loggers while preserving warnings/errors
    logging.getLogger("uvicorn.access").setLevel(logging.WARNING)
    logging.getLogger("aiokafka").setLevel(logging.WARNING)


def get_logger(name: str) -> logging.Logger:
    """Return a named logger."""
    return logging.getLogger(name)
