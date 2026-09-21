"""Webhook ingestion: HMAC verification, event deduplication, and
application of PSP events to the payment state machine.

Dedup happens at the storage layer: the (provider, event_id) unique index
means the same event delivered twice — the default behavior of PSPs doing
at-least-once delivery — is stored once, and replays short-circuit with a
200 before any state change.
"""

import hashlib
import hmac
import json
import logging
from datetime import UTC, datetime

from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from payflow.exceptions import IllegalTransition, WebhookSignatureError
from payflow.ledger import record
from payflow.models import GatewayEvent, Payment
from payflow.state_machine import PaymentEventType, PaymentStatus, WEBHOOK_EVENT_MAP, transition

log = logging.getLogger("payflow.webhooks")


class WebhookEvent(BaseModel):
    event_id: str = Field(min_length=1, max_length=255)
    payment_ref: str = Field(min_length=1, max_length=255)
    type: str
    amount: str | None = None
    currency: str | None = None


def verify_signature(secret: str, raw_body: bytes, signature_header: str | None) -> None:
    if not signature_header:
        raise WebhookSignatureError("missing signature header")
    expected = hmac.new(secret.encode(), raw_body, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected, signature_header.strip().lower()):
        raise WebhookSignatureError("invalid webhook signature")


async def store_event(session: AsyncSession, provider: str, event: WebhookEvent) -> bool:
    """Persist the event under its unique key. Returns False for duplicates."""
    stmt = (
        pg_insert(GatewayEvent)
        .values(
            provider=provider,
            event_id=event.event_id,
            payment_ref=event.payment_ref,
            event_type=event.type,
            amount=event.amount,
            payload=event.model_dump(),
        )
        .on_conflict_do_nothing(
            index_elements=["provider", "event_id"],
        )
        .returning(GatewayEvent.id)
    )
    result = await session.execute(stmt)
    return result.scalar_one_or_none() is not None


async def process_event(session: AsyncSession, provider: str, event: WebhookEvent) -> dict:
    """Apply a (already deduplicated) webhook event to the payment lifecycle."""
    payment = (
        await session.execute(select(Payment).where(Payment.gateway_ref == event.payment_ref))
    ).scalar_one_or_none()

    if payment is None:
        # Unknown transaction: never drop it silently — flag for reconciliation.
        log.warning("webhook for unknown payment_ref=%s provider=%s", event.payment_ref, provider)
        return {"status": "unmatched", "payment_ref": event.payment_ref}

    target = WEBHOOK_EVENT_MAP.get(event.type)
    if target is None:
        return {"status": "ignored", "reason": f"unknown event type {event.type}"}

    try:
        payment.status = transition(payment.status, target)
    except IllegalTransition:
        # e.g. a delayed "authorized" webhook arriving after capture. The
        # ledger keeps the event; state stays correct.
        await record(session, payment.id, PaymentEventType.WEBHOOK_RECEIVED, {
            "provider": provider, "event": event.model_dump(), "outcome": "stale_event_ignored",
        })
        return {"status": "stale", "payment_id": str(payment.id)}

    if event.type == "payment_settled":
        await record(session, payment.id, PaymentEventType.SETTLED, {
            "provider": provider, "event_id": event.event_id,
        })
    elif event.type == "payment_refunded":
        await record(session, payment.id, PaymentEventType.REFUNDED, {"provider": provider})
    elif event.type == "payment_failed":
        await record(session, payment.id, PaymentEventType.FAILED, {"provider": provider})
    else:
        await record(session, payment.id, PaymentEventType.WEBHOOK_RECEIVED, {
            "provider": provider, "event": event.model_dump(),
        })
    return {"status": "applied", "payment_id": str(payment.id), "new_status": payment.status}


async def mark_processed(session: AsyncSession, provider: str, event_id: str) -> None:
    row = (
        await session.execute(
            select(GatewayEvent).where(
                GatewayEvent.provider == provider, GatewayEvent.event_id == event_id
            )
        )
    ).scalar_one_or_none()
    if row and row.processed_at is None:
        row.processed_at = datetime.now(UTC)
