"""Safe retry with exponential backoff and full jitter.

Retries are ONLY safe for operations that are idempotent on the gateway
side. Every mutating call in PayFlow carries the payment's idempotency key
to the gateway, so a retried charge can never double-charge — the gateway
recognizes the key and returns the original result.
"""

import asyncio
import random
from collections.abc import Awaitable, Callable

from payflow.exceptions import GatewayError, GatewayRefused, GatewayTimeout

# Explicit, conservative default: timeouts are retried (outcome may have
# been recorded gateway-side, and the idempotency key makes it safe);
# hard refusals are not (they will fail again).
RETRYABLE_ERRORS: tuple[type[Exception], ...] = (GatewayTimeout,)


async def with_retry(
    operation: Callable[[], Awaitable],
    *,
    max_attempts: int = 3,
    base_delay_s: float = 0.2,
    max_delay_s: float = 2.0,
    retry_on: tuple[type[Exception], ...] = RETRYABLE_ERRORS,
    on_retry: Callable[[int, Exception], None] | None = None,
):
    """Run `operation` with bounded retries. Non-retryable errors raise
    immediately; retryable errors are re-raised after the final attempt."""
    last_error: Exception | None = None
    for attempt in range(1, max_attempts + 1):
        try:
            return await operation()
        except GatewayRefused:
            raise
        except retry_on as exc:  # type: ignore[misc]
            last_error = exc
            if attempt == max_attempts:
                raise
            delay = min(max_delay_s, base_delay_s * (2 ** (attempt - 1)))
            delay = random.uniform(0, delay)  # full jitter
            if on_retry is not None:
                on_retry(attempt, exc)
            await asyncio.sleep(delay)
    raise last_error  # pragma: no cover
