"""Payment API: create (idempotent), read, refund (idempotent), ledger."""

import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Header, HTTPException, Request
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from payflow.db import get_session
from payflow.exceptions import (
    GatewayUnavailable,
    IdempotencyConflict,
    InFlightRequest,
)
from payflow.idempotency import lookup_replay, request_fingerprint, reserve
from payflow.models import Payment, PaymentEvent
from payflow.orchestrator import create_payment, refund_payment
from payflow.runtime import get_runtime
from payflow.schemas import PaymentCreate, PaymentOut
from payflow.state_machine import PaymentStatus

router = APIRouter(prefix="/v1/payments", tags=["payments"])

SessionDep = Annotated[AsyncSession, Depends(get_session)]


def _to_out(payment: Payment) -> PaymentOut:
    return PaymentOut(
        id=str(payment.id),
        merchant_ref=payment.merchant_ref,
        amount=str(payment.amount),
        currency=payment.currency,
        status=payment.status,
        gateway=payment.gateway,
        gateway_ref=payment.gateway_ref,
        failure_reason=payment.failure_reason,
    )


@router.post("", status_code=201, response_model=PaymentOut)
async def create_payment_endpoint(
    body: PaymentCreate,
    request: Request,
    session: SessionDep,
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
) -> PaymentOut:
    runtime = get_runtime()
    fingerprint = request_fingerprint(body.model_dump(mode="json"))

    if idempotency_key:
        replay = await lookup_replay(session, idempotency_key)
        if replay is not None:
            stored_status, stored_body = replay
            payment = (
                await session.execute(
                    select(Payment).where(Payment.id == uuid.UUID(stored_body["id"]))
                )
            ).scalar_one_or_none()
            if payment is not None:
                return _to_out(payment)  # exact replay, no second charge
        try:
            await reserve(session, idempotency_key, "payment.create", fingerprint)
        except IdempotencyConflict:
            raise HTTPException(422, "Idempotency-Key reused with a different request body")
        except InFlightRequest:
            raise HTTPException(409, "An identical request is currently being processed")
        await session.commit()

    payment = Payment(
        merchant_ref=body.merchant_ref,
        amount=body.amount,
        currency=body.currency.upper(),
        status=PaymentStatus.INITIATED.value,
    )
    session.add(payment)
    await session.flush()

    try:
        await create_payment(session, payment, runtime.registry, idempotency_key)
    except GatewayUnavailable:
        await session.commit()
        raise HTTPException(503, "All payment gateways are unavailable; payment recorded as failed")

    await session.commit()
    await session.refresh(payment)
    return _to_out(payment)


@router.get("/{payment_id}", response_model=PaymentOut)
async def get_payment(payment_id: uuid.UUID, session: SessionDep) -> PaymentOut:
    payment = (
        await session.execute(select(Payment).where(Payment.id == payment_id))
    ).scalar_one_or_none()
    if payment is None:
        raise HTTPException(404, "Payment not found")
    return _to_out(payment)


@router.get("/{payment_id}/events")
async def get_payment_events(payment_id: uuid.UUID, session: SessionDep) -> dict:
    rows = (
        await session.execute(
            select(PaymentEvent)
            .where(PaymentEvent.payment_id == payment_id)
            .order_by(PaymentEvent.id)
        )
    ).scalars().all()
    if not rows:
        exists = (
            await session.execute(select(Payment.id).where(Payment.id == payment_id))
        ).scalar_one_or_none()
        if exists is None:
            raise HTTPException(404, "Payment not found")
    return {
        "payment_id": str(payment_id),
        "events": [
            {"id": r.id, "type": r.event_type, "payload": r.payload, "at": r.created_at.isoformat()}
            for r in rows
        ],
    }


@router.post("/{payment_id}/refund", response_model=PaymentOut)
async def refund_payment_endpoint(
    payment_id: uuid.UUID,
    session: SessionDep,
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
) -> PaymentOut:
    runtime = get_runtime()
    payment = (
        await session.execute(select(Payment).where(Payment.id == payment_id))
    ).scalar_one_or_none()
    if payment is None:
        raise HTTPException(404, "Payment not found")
    if PaymentStatus(payment.status) not in (PaymentStatus.CAPTURED, PaymentStatus.SETTLED):
        raise HTTPException(409, f"Payment in status '{payment.status}' cannot be refunded")

    refund_scope = f"payment.refund:{payment_id}"
    if idempotency_key:
        replay = await lookup_replay(session, idempotency_key)
        if replay is not None and replay[1].get("scope") == refund_scope:
            return PaymentOut(**replay[1]["payment"])
        try:
            await reserve(session, idempotency_key, refund_scope, payment.gateway_ref or "")
        except IdempotencyConflict:
            raise HTTPException(422, "Idempotency-Key reused with a different request")
        except InFlightRequest:
            raise HTTPException(409, "Refund already in progress")

    try:
        await refund_payment(session, payment, runtime.registry, idempotency_key)
    except GatewayUnavailable:
        await session.commit()
        raise HTTPException(503, "Gateway unavailable for refund; try again")
    await session.commit()
    await session.refresh(payment)
    return _to_out(payment)
