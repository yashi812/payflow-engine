"""Idempotent request handling.

The database is the source of truth: a reservation is an INSERT with
ON CONFLICT DO NOTHING on the idempotency key, so exactly one concurrent
request can win the key even across replicas. Redis is deliberately not
used here — losing the idempotency store means charging twice, which is
the one failure this subsystem must never have.
"""

import hashlib
import json
from dataclasses import dataclass

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from payflow.exceptions import IdempotencyConflict, InFlightRequest
from payflow.models import IdempotencyRecord


@dataclass
class IdempotencyReservation:
    key: str
    request_hash: str


def request_fingerprint(payload: dict) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


async def reserve(
    session: AsyncSession, key: str, scope: str, fingerprint: str
) -> IdempotencyReservation:
    """Claim the idempotency key. Returns the reservation when this request
    owns the key; raises on replay/conflict so the caller can short-circuit."""
    stmt = (
        pg_insert(IdempotencyRecord)
        .values(key=key, scope=scope, request_hash=fingerprint, status="in_flight")
        .on_conflict_do_nothing(index_elements=["key"])
        .returning(IdempotencyRecord.key)
    )
    result = await session.execute(stmt)
    if result.scalar_one_or_none() is not None:
        return IdempotencyReservation(key=key, request_hash=fingerprint)

    # We lost the race: this is a replay. Validate it matches the original.
    record = (await session.execute(select(IdempotencyRecord).where(IdempotencyRecord.key == key))).scalar_one()
    if record.request_hash != fingerprint:
        raise IdempotencyConflict(key)
    if record.status == "in_flight":
        raise InFlightRequest(key)
    record.response_status = record.response_status  # loaded for the caller
    return IdempotencyReservation(key=key, request_hash=record.request_hash)


async def complete(
    session: AsyncSession,
    key: str,
    response_status: int,
    response_body: dict,
) -> None:
    record = (await session.execute(select(IdempotencyRecord).where(IdempotencyRecord.key == key))).scalar_one()
    record.status = "completed"
    record.response_status = response_status
    record.response_body = response_body


async def lookup_replay(session: AsyncSession, key: str) -> tuple[int, dict] | None:
    """Return the stored (status, body) of a completed replay, if any."""
    record = (await session.execute(select(IdempotencyRecord).where(IdempotencyRecord.key == key))).scalar_one()
    if record and record.status == "completed" and record.response_body is not None:
        assert record.response_status is not None
        return record.response_status, record.response_body
    return None
