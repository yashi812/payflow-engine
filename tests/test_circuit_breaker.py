"""Circuit breaker behavior against a fake Redis (no live infra needed)."""

import pytest

from payflow.circuit_breaker import BreakerConfig, CircuitBreaker


class FakeRedis:
    """Minimal async redis stand-in: get/set/ttl/incr/expire/delete."""

    def __init__(self):
        self.data: dict[str, str] = {}
        self.expiry: dict[str, float] = {}
        self.clock = 0.0

    async def get(self, key):
        if key in self.expiry and self.clock >= self.expiry[key]:
            self.data.pop(key, None)
            self.expiry.pop(key, None)
            return None
        return self.data.get(key)

    async def set(self, key, value, ttl=None):
        self.data[key] = value
        if ttl:
            self.expiry[key] = self.clock + ttl

    async def incr(self, key):
        current = int(self.data.get(key, 0)) + 1
        self.data[key] = str(current)
        return current

    async def ttl(self, key):
        if key not in self.expiry:
            return None
        return max(0, int(self.expiry[key] - self.clock))

    async def expire(self, key, ttl):
        if key in self.data:
            self.expiry[key] = self.clock + ttl

    async def delete(self, *keys):
        for key in keys:
            self.data.pop(key, None)
            self.expiry.pop(key, None)

    def advance(self, seconds):
        self.clock += seconds


def make_breaker(redis, **kwargs):
    config = BreakerConfig(
        failure_threshold=kwargs.get("failure_threshold", 3),
        reset_timeout_s=kwargs.get("reset_timeout_s", 30),
        half_open_max=kwargs.get("half_open_max", 2),
    )
    return CircuitBreaker(redis, "test-gateway", config, clock=lambda: redis.clock)


async def test_stays_closed_under_threshold():
    r = FakeRedis()
    breaker = make_breaker(r)
    for _ in range(2):
        assert await breaker.allow()
        await breaker.record_failure()
    assert await breaker.allow()  # still closed at threshold-1


async def test_opens_after_threshold_and_blocks():
    r = FakeRedis()
    breaker = make_breaker(r)
    for _ in range(3):
        await breaker.record_failure()
    assert not await breaker.allow()  # open, window not elapsed


async def test_half_open_after_timeout_allows_bounded_probes():
    r = FakeRedis()
    breaker = make_breaker(r, reset_timeout_s=30, half_open_max=2)
    for _ in range(3):
        await breaker.record_failure()
    r.advance(31)
    assert await breaker.allow()  # probe 1
    assert await breaker.allow()  # probe 2
    assert not await breaker.allow()  # beyond half_open_max


async def test_success_closes_breaker_and_resets_count():
    r = FakeRedis()
    breaker = make_breaker(r)
    for _ in range(3):
        await breaker.record_failure()
    r.advance(31)
    await breaker.allow()
    await breaker.record_success()
    snap = await breaker.snapshot()
    assert snap["state"] == "closed"
    assert snap["failures"] == 0
    assert await breaker.allow()


async def test_failing_probe_reopens():
    r = FakeRedis()
    breaker = make_breaker(r)
    for _ in range(3):
        await breaker.record_failure()
    r.advance(31)
    await breaker.allow()
    await breaker.record_failure()
    assert not await breaker.allow()
    snap = await breaker.snapshot()
    assert snap["state"] == "open"
    assert snap["reset_in_s"] > 0
