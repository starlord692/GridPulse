"""WebSocket connection manager with Redis Pub/Sub real-time fan-out."""

import asyncio
import json
from contextlib import suppress
from typing import Any

from fastapi import WebSocket
from gridpulse_shared.logging import get_logger
from gridpulse_shared.redis_client import GridRedisClient

logger = get_logger(__name__)


class WebSocketManager:
    """Manages active dashboard WebSocket connections and broadcasts backend events."""

    def __init__(self, redis_client: GridRedisClient) -> None:
        self.redis_client = redis_client
        self.connections: set[WebSocket] = set()
        self._listener_task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()

    async def connect(self, websocket: WebSocket) -> None:
        await websocket.accept()
        self.connections.add(websocket)
        logger.info(
            "WebSocket client connected",
            extra={"extra_fields": {"active_connections": len(self.connections)}},
        )

    def disconnect(self, websocket: WebSocket) -> None:
        self.connections.discard(websocket)
        logger.info(
            "WebSocket client disconnected",
            extra={"extra_fields": {"active_connections": len(self.connections)}},
        )

    async def broadcast(self, message: dict[str, Any]) -> None:
        if not self.connections:
            return
        payload_text = json.dumps(message, default=str)
        dead: list[WebSocket] = []
        for ws in list(self.connections):
            try:
                await ws.send_text(payload_text)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.disconnect(ws)

    async def _pubsub_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                async for event in self.redis_client.subscribe_ws_events():
                    if self._stop_event.is_set():
                        break
                    await self.broadcast(event)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.warning("WebSocket Redis Pub/Sub listener reconnecting: %s", exc)
                await asyncio.sleep(2.0)

    def start_listener(self) -> None:
        if self._listener_task is None:
            self._listener_task = asyncio.create_task(
                self._pubsub_loop(), name="ws-redis-pubsub-listener"
            )

    async def stop_listener(self) -> None:
        self._stop_event.set()
        if self._listener_task is not None:
            self._listener_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._listener_task
            self._listener_task = None
