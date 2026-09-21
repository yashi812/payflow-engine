"""Append-only ledger writes. Nothing mutates a payment without a
corresponding ledger entry, which is what reconciliation audits against."""

import uuid
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from payflow.models import PaymentEvent


async def record(
    session: AsyncSession,
    payment_id: uuid.UUID,
    event_type: str,
    payload: dict[str, Any] | None = None,
) -> None:
    session.add(
        PaymentEvent(
            payment_id=payment_id,
            event_type=event_type,
            payload=payload or {},
        )
    )
