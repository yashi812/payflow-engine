"""Redis-backed circuit breaker per payment gateway.

States: closed -> open (after N consecutive failures) -> half-open (after
reset timeout) -> closed (on a successful probe) or back to open (on a
failing probe). Half-open admits a bounded number of probe requests so a
recovering gateway is not stampeded.

The open window is tracked with an explicit `open_until` timestamp instead
of a key TTL, so the open -> half-open transition is deterministic even if
the Redis key outlives the window.
"""

import time
from dataclasses import dataclass
from typing import Callable


@dataclass
class BreakerConfig:
    failure_threshold: int = 5
    reset_timeout_s: float = 30.0
    half_open_max: int = 3


class CircuitBreaker:
    def __init__(
        self,
        redis,
        name: str,
        config: BreakerConfig | None = None,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.redis = redis
        self.name = name
        self.config = config or BreakerConfig()
        self.clock = clock
        self._prefix = f"payflow:cb:{name}"

    def _state_key(self) -> str:
        return f"{self._prefix}:state"

    def _open_until_key(self) -> str:
        return f"{self._prefix}:open_until"

    async def allow(self) -> bool:
        """Whether a request may be attempted through this gateway now."""
        state = await self.redis.get(self._state_key())
        if state == "open":
            open_until = float(await self.redis.get(self._open_until_key()) or 0)
            if self.clock() >= open_until:
                await self._set_state("half_open")
                state = "half_open"
            else:
                return False
        if state == "half_open":
            probes = await self.redis.incr(f"{self._prefix}:probes")
            await self.redis.expire(f"{self._prefix}:probes", int(self.config.reset_timeout_s) + 10)
            return probes <= self.config.half_open_max
        return True

    async def record_success(self) -> None:
        await self.redis.delete(
            f"{self._prefix}:failures", f"{self._prefix}:probes", self._open_until_key()
        )
        await self._set_state("closed")

    async def record_failure(self) -> None:
        failures = await self.redis.incr(f"{self._prefix}:failures")
        await self.redis.expire(f"{self._prefix}:failures", 120)
        await self.redis.delete(f"{self._prefix}:probes")
        state = await self._current_state()
        if state == "half_open" or failures >= self.config.failure_threshold:
            await self._open()

    async def _open(self) -> None:
        open_until = self.clock() + self.config.reset_timeout_s
        await self.redis.set(self._open_until_key(), str(open_until))
        await self._set_state("open")

    async def _current_state(self) -> str:
        state = await self.redis.get(self._state_key())
        return state or "closed"

    async def _set_state(self, state: str) -> None:
        await self.redis.set(self._state_key(), state)

    async def snapshot(self) -> dict:
        state = await self._current_state()
        reset_in = 0.0
        if state == "open":
            open_until = float(await self.redis.get(self._open_until_key()) or 0)
            reset_in = max(open_until - self.clock(), 0.0)
        return {
            "gateway": self.name,
            "state": state,
            "failures": int(await self.redis.get(f"{self._prefix}:failures") or 0),
            "reset_in_s": round(reset_in, 1),
        }
