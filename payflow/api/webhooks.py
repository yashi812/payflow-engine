"""Webhook receiver for PSP callbacks.

Pipeline per delivery: verify HMAC -> validate payload -> dedup on the
(provider, event_id) unique index -> publish to Kafka (or process inline)
-> always 2xx so the PSP's at-least-once redelivery does not storm us.
Duplicates and unprocessable events are acknowledged, not retried forever.
"""

import json
import logging
from typing import Annotated

from fastapi import APIRouter, Depends, Header, HTTPException, Request
from sqlalchemy.ext.asyncio import AsyncSession

from payflow.config import get_settings
from payflow.db import get_session
from payflow.exceptions import WebhookSignatureError
from payflow.runtime import get_runtime
from payflow.webhooks.kafka import publish
from payflow.webhooks.processor import (
    WebhookEvent,
    mark_processed,
    process_event,
    store_event,
    verify_signature,
)

log = logging.getLogger("payflow.webhooks")
router = APIRouter(prefix="/webhooks", tags=["webhooks"])

SessionDep = Annotated[AsyncSession, Depends(get_session)]


@router.post("/{provider}")
async def receive_webhook(
    provider: str,
    request: Request,
    session: SessionDep,
    x_signature: Annotated[str | None, Header(alias="X-Signature")] = None,
) -> dict:
    raw = await request.body()
    secret = get_settings().webhook_hmac_secret
    try:
        verify_signature(secret, raw, x_signature)
    except WebhookSignatureError as exc:
        raise HTTPException(401, str(exc))

    try:
        event = WebhookEvent.model_validate(json.loads(raw))
    except Exception:
        # Malformed body: acknowledge so the PSP stops redelivering, but log it.
        log.warning("malformed webhook from %s", provider)
        return {"status": "rejected", "reason": "malformed payload"}

    is_new = await store_event(session, provider, event)
    await session.commit()
    if not is_new:
        return {"status": "duplicate", "event_id": event.event_id}

    runtime = get_runtime()
    queued = await publish(runtime.producer, {"provider": provider, **event.model_dump()})
    if queued:
        return {"status": "queued", "event_id": event.event_id}

    result = await process_event(session, provider, event)
    await mark_processed(session, provider, event.event_id)
    await session.commit()
    return result
