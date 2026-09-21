import asyncio

import pytest

from payflow.exceptions import GatewayRefused, GatewayTimeout
from payflow.retry import with_retry


class Flaky:
    def __init__(self, failures: int, error_cls=GatewayTimeout):
        self.remaining = failures
        self.calls = 0
        self.error_cls = error_cls

    async def __call__(self):
        self.calls += 1
        if self.remaining > 0:
            self.remaining -= 1
            raise self.error_cls("boom")
        return "ok"


async def test_retries_timeout_then_succeeds(monkeypatch):
    monkeypatch.setattr(asyncio, "sleep", async_noop)
    flaky = Flaky(failures=2)
    assert await with_retry(flaky, max_attempts=3, base_delay_s=0) == "ok"
    assert flaky.calls == 3


async def test_gives_up_after_max_attempts(monkeypatch):
    monkeypatch.setattr(asyncio, "sleep", async_noop)
    flaky = Flaky(failures=10)
    with pytest.raises(GatewayTimeout):
        await with_retry(flaky, max_attempts=3, base_delay_s=0)
    assert flaky.calls == 3


async def test_refusals_are_never_retried():
    flaky = Flaky(failures=10, error_cls=GatewayRefused)
    with pytest.raises(GatewayRefused):
        await with_retry(flaky, max_attempts=3, base_delay_s=0)
    assert flaky.calls == 1  # no retry on a hard refusal


async def test_non_retryable_errors_raise_immediately():
    class WeirdError(Exception):
        pass

    flaky = Flaky(failures=1, error_cls=WeirdError)
    with pytest.raises(WeirdError):
        await with_retry(flaky, max_attempts=3, base_delay_s=0, retry_on=(GatewayTimeout,))
    assert flaky.calls == 1


async def async_noop(_):
    return None
