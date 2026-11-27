"""Distributed reliability primitives: bounded retries with jitter and graceful shutdown."""

import asyncio
import random
from collections.abc import Awaitable, Callable
from typing import TypeVar

from gridpulse_shared.logging import get_logger

logger = get_logger(__name__)
T = TypeVar("T")


class NonRetryableError(Exception):
    """Raised when an operation fails permanently and must route to DLQ immediately."""


class RetryExhaustedError(Exception):
    """Raised when bounded retries are exhausted for a transient failure."""

    def __init__(self, attempts: int, last_error: Exception) -> None:
        self.attempts = attempts
        self.last_error = last_error
        super().__init__(f"Exhausted {attempts} attempts; last error: {last_error}")


async def retry_async(
    operation: Callable[[], Awaitable[T]],
    *,
    max_retries: int = 3,
    base_delay_seconds: float = 0.2,
    max_delay_seconds: float = 5.0,
    retryable_exceptions: tuple[type[Exception], ...] = (Exception,),
    operation_name: str = "async_operation",
    rng: random.Random | None = None,
) -> tuple[T, int]:
    """Execute an async operation with bounded exponential backoff and full jitter.

    Returns:
        Tuple of (operation_result, retry_count_used).
    """
    prng = rng or random.Random()
    attempt = 0
    while True:
        try:
            result = await operation()
            return result, attempt
        except NonRetryableError:
            raise
        except retryable_exceptions as exc:
            if attempt >= max_retries:
                logger.error(
                    "Retry budget exhausted",
                    extra={"extra_fields": {"operation": operation_name, "attempts": attempt + 1}},
                    exc_info=exc,
                )
                raise RetryExhaustedError(attempts=attempt + 1, last_error=exc) from exc

            cap = min(max_delay_seconds, base_delay_seconds * (2**attempt))
            delay = prng.uniform(cap * 0.5, cap)
            attempt += 1
            logger.warning(
                "Transient failure; backing off before retry",
                extra={
                    "extra_fields": {
                        "operation": operation_name,
                        "retry_attempt": attempt,
                        "delay_seconds": round(delay, 3),
                        "error": str(exc),
                    }
                },
            )
            await asyncio.sleep(delay)


class ShutdownCoordinator:
    """Coordinates graceful shutdown across async consumer loops and web servers."""

    def __init__(self) -> None:
        self._event = asyncio.Event()

    def trigger(self) -> None:
        self._event.set()

    @property
    def is_shutting_down(self) -> bool:
        return self._event.is_set()

    async def wait(self) -> None:
        await self._event.wait()
