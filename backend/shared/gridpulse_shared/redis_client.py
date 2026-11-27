"""Redis caching, service heartbeat, and WebSocket Pub/Sub integration."""

import json
import time
from collections.abc import AsyncGenerator
from typing import Any

from redis.asyncio import Redis
from redis.exceptions import RedisError

from gridpulse_shared.config import Settings
from gridpulse_shared.logging import get_logger

logger = get_logger(__name__)


class GridRedisClient:
    """Resilient async Redis wrapper that degrades gracefully when Redis is unreachable."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.client: Redis = Redis.from_url(
            settings.redis_url,
            decode_responses=True,
            socket_timeout=settings.redis_socket_timeout_seconds,
            socket_connect_timeout=settings.redis_socket_timeout_seconds,
        )

    async def check_health(self) -> tuple[bool, float, str | None]:
        start = time.perf_counter()
        try:
            await self.client.ping()
            latency_ms = round((time.perf_counter() - start) * 1000.0, 2)
            return True, latency_ms, None
        except RedisError as exc:
            latency_ms = round((time.perf_counter() - start) * 1000.0, 2)
            return False, latency_ms, str(exc)

    async def set_json(self, key: str, value: dict[str, Any], ttl_seconds: int = 300) -> bool:
        try:
            await self.client.set(key, json.dumps(value, default=str), ex=ttl_seconds)
            return True
        except RedisError as exc:
            logger.warning("Redis set_json failed for %s: %s", key, exc)
            return False

    async def get_json(self, key: str) -> dict[str, Any] | None:
        try:
            raw = await self.client.get(key)
            if not raw:
                return None
            loaded = json.loads(raw)
            return loaded if isinstance(loaded, dict) else None
        except (RedisError, json.JSONDecodeError) as exc:
            logger.warning("Redis get_json failed for %s: %s", key, exc)
            return None

    async def publish_ws_event(self, event_type: str, data: dict[str, Any]) -> bool:
        """Broadcast a real-time event to API Gateway WebSocket subscribers via Pub/Sub."""
        envelope = {"type": event_type, "data": data}
        try:
            await self.client.publish(
                self.settings.redis_pubsub_channel,
                json.dumps(envelope, default=str),
            )
            return True
        except RedisError as exc:
            logger.warning("Redis Pub/Sub publish failed (%s): %s", event_type, exc)
            return False

    async def subscribe_ws_events(self) -> AsyncGenerator[dict[str, Any], None]:
        """Yield parsed JSON events from the shared WebSocket Pub/Sub channel."""
        pubsub = self.client.pubsub()
        await pubsub.subscribe(self.settings.redis_pubsub_channel)
        try:
            async for message in pubsub.listen():
                if message.get("type") != "message":
                    continue
                raw_data = message.get("data")
                if not isinstance(raw_data, str):
                    continue
                try:
                    parsed = json.loads(raw_data)
                    if isinstance(parsed, dict):
                        yield parsed
                except json.JSONDecodeError:
                    continue
        finally:
            await pubsub.unsubscribe(self.settings.redis_pubsub_channel)
            close_pubsub = getattr(pubsub, "aclose", pubsub.close)
            await close_pubsub()

    async def increment_rate_limit(self, key: str, window_seconds: int = 60) -> int | None:
        """Fixed-window counter for API rate limiting; returns None if Redis unavailable."""
        try:
            count = int(await self.client.incr(key))
            if count == 1:
                await self.client.expire(key, window_seconds)
            return count
        except RedisError:
            return None

    async def close(self) -> None:
        close_client = getattr(self.client, "aclose", self.client.close)
        await close_client()
