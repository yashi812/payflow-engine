"""In-process mock PSPs with controllable chaos.

Two gateways with independent, operator-settable failure profiles
(timeout rate, refusal rate, latency range). These exist so the failure
handling — retries, breakers, failover — can be exercised deterministically
in load tests instead of trusting an external sandbox to misbehave on cue.
"""

import asyncio
import random
import uuid
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal

from payflow.exceptions import GatewayRefused, GatewayTimeout
from payflow.gateways.base import ChargeRequest, GatewayClient, GatewayResult, SettlementRow


@dataclass
class ChaosProfile:
    timeout_rate: float = 0.0
    refusal_rate: float = 0.0
    latency_ms: tuple[int, int] = (20, 120)


@dataclass
class _ChargeRecord:
    ref: str
    idempotency_key: str
    amount: Decimal
    currency: str
    status: str
    created_at: datetime
    duplicates: int = 0


@dataclass
class _GatewayState:
    profile: ChaosProfile = field(default_factory=ChaosProfile)
    charges: dict[str, _ChargeRecord] = field(default_factory=dict)  # by idempotency key


class MockGateway(GatewayClient):
    def __init__(self, name: str, seed: int | None = None):
        self.name = name
        self._rng = random.Random(seed)
        self._state = _GatewayState()

    # -- operator controls (used by /admin endpoints and chaos scripts) ----
    @property
    def profile(self) -> ChaosProfile:
        return self._state.profile

    def set_chaos(
        self,
        timeout_rate: float | None = None,
        refusal_rate: float | None = None,
        latency_ms: tuple[int, int] | None = None,
    ) -> ChaosProfile:
        p = self._state.profile
        if timeout_rate is not None:
            p.timeout_rate = max(0.0, min(1.0, timeout_rate))
        if refusal_rate is not None:
            p.refusal_rate = max(0.0, min(1.0, refusal_rate))
        if latency_ms is not None:
            p.latency_ms = latency_ms
        return p

    # -- PSP operations ----------------------------------------------------
    async def charge(self, request: ChargeRequest) -> GatewayResult:
        p = self._state.profile
        await asyncio.sleep(self._rng.uniform(*p.latency_ms) / 1000)

        # Idempotent replay: same key -> same result, never a second charge.
        if request.idempotency_key in self._state.charges:
            rec = self._state.charges[request.idempotency_key]
            rec.duplicates += 1
            return GatewayResult(ref=rec.ref, status=rec.status, raw={"replayed": True})

        if self._rng.random() < p.timeout_rate:
            raise GatewayTimeout(f"{self.name}: charge timed out")
        if self._rng.random() < p.refusal_rate:
            raise GatewayRefused(f"{self.name}: charge refused by issuer")

        ref = f"{self.name}-{uuid.uuid4().hex[:12]}"
        rec = _ChargeRecord(
            ref=ref,
            idempotency_key=request.idempotency_key,
            amount=request.amount,
            currency=request.currency,
            status="captured",
            created_at=datetime.now(UTC),
        )
        self._state.charges[request.idempotency_key] = rec
        return GatewayResult(ref=ref, status="captured", raw={"gateway": self.name})

    async def refund(self, gateway_ref: str, amount: Decimal, idempotency_key: str) -> GatewayResult:
        p = self._state.profile
        await asyncio.sleep(self._rng.uniform(*p.latency_ms) / 1000)
        if self._rng.random() < p.timeout_rate:
            raise GatewayTimeout(f"{self.name}: refund timed out")
        if self._rng.random() < p.refusal_rate:
            raise GatewayRefused(f"{self.name}: refund refused")
        return GatewayResult(ref=f"{gateway_ref}-rf-{uuid.uuid4().hex[:6]}", status="refunded", raw={})

    def settlement_report(self, day: date) -> list[SettlementRow]:
        rows = []
        for rec in self._state.charges.values():
            if rec.created_at.date() != day:
                continue
            rows.append(
                SettlementRow(
                    ref=rec.ref,
                    amount=rec.amount,
                    currency=rec.currency,
                    status=rec.status,
                    duplicates=rec.duplicates,
                )
            )
        return rows
