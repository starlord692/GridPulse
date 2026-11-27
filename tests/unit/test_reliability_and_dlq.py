import random

import pytest
from gridpulse_shared.reliability import (
    NonRetryableError,
    RetryExhaustedError,
    ShutdownCoordinator,
    retry_async,
)


@pytest.mark.unit
async def test_retry_async_recovers_after_transient_failures() -> None:
    attempts = 0

    async def flaky_op() -> str:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise ConnectionError("Temporary connection drop")
        return "ok"

    result, retries = await retry_async(
        flaky_op,
        max_retries=3,
        base_delay_seconds=0.005,
        retryable_exceptions=(ConnectionError,),
        rng=random.Random(1),
    )
    assert result == "ok"
    assert retries == 2


@pytest.mark.unit
async def test_retry_async_exhausts_budget_and_raises() -> None:
    async def always_fails() -> None:
        raise TimeoutError("DB timeout")

    with pytest.raises(RetryExhaustedError) as exc_info:
        await retry_async(
            always_fails,
            max_retries=2,
            base_delay_seconds=0.005,
            retryable_exceptions=(TimeoutError,),
            rng=random.Random(1),
        )
    assert exc_info.value.attempts == 3


@pytest.mark.unit
async def test_non_retryable_error_bypasses_retries() -> None:
    calls = 0

    async def bad_op() -> None:
        nonlocal calls
        calls += 1
        raise NonRetryableError("Permanent schema error")

    with pytest.raises(NonRetryableError):
        await retry_async(bad_op, max_retries=4, base_delay_seconds=0.01)
    assert calls == 1


@pytest.mark.unit
def test_shutdown_coordinator_signals_cleanly() -> None:
    coord = ShutdownCoordinator()
    assert coord.is_shutting_down is False
    coord.trigger()
    assert coord.is_shutting_down is True
