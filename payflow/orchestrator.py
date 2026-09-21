"""Payment orchestration: routing, failover, and lifecycle writes.

A create-payment request:
  1. reserves the idempotency key (DB-level, safe under concurrency)
  2. walks the gateway list in priority order, skipping open breakers
  3. charges with safe retries (idempotency key forwarded to the gateway)
  4. records every attempt in the ledger and advances the state machine
  5. stores the response against the idempotency key for exact replays
"""

import uuid
from dataclasses import dataclass

from sqlalchemy.ext.asyncio import AsyncSession

from payflow.exceptions import GatewayError, GatewayUnavailable
from payflow.gateways.base import ChargeRequest, GatewayClient
from payflow.gateways.registry import GatewayRegistry
from payflow.ledger import record
from payflow.models import Payment
from payflow.state_machine import PaymentEventType, PaymentStatus, transition
from payflow.idempotency import complete as complete_idempotency
from payflow.retry import with_retry


@dataclass
class OrchestrationResult:
    payment: Payment
    gateway: str | None


async def _charge_through(gateway: GatewayClient, payment: Payment, idempotency_key: str):
    request = ChargeRequest(
        payment_id=str(payment.id),
        idempotency_key=idempotency_key or f"payflow-{payment.id}",
        amount=payment.amount,
        currency=payment.currency,
        merchant_ref=payment.merchant_ref,
    )
    return await with_retry(lambda: gateway.charge(request))


async def create_payment(
    session: AsyncSession,
    payment: Payment,
    registry: GatewayRegistry,
    idempotency_key: str | None,
) -> OrchestrationResult:
    """Charge `payment` (already persisted with status=initiated) through the
    first healthy gateway. Raises GatewayUnavailable only if every gateway
    is down; the payment is left FAILED with a ledger trail."""
    await record(session, payment.id, PaymentEventType.CREATED, {
        "amount": str(payment.amount), "currency": payment.currency,
    })

    failures: list[dict] = []
    for gateway in registry.ordered():
        breaker = registry.breaker(gateway.name)
        if not await breaker.allow():
            failures.append({"gateway": gateway.name, "reason": "circuit_open"})
            continue
        try:
            result = await _charge_through(gateway, payment, idempotency_key or "")
        except GatewayError as exc:
            await breaker.record_failure()
            failures.append({"gateway": gateway.name, "reason": type(exc).__name__, "detail": str(exc)})
            await record(session, payment.id, PaymentEventType.GATEWAY_FAILURE, {
                "gateway": gateway.name, "error": type(exc).__name__, "detail": str(exc),
            })
            continue
        await breaker.record_success()
        payment.status = transition(payment.status, PaymentStatus.AUTHORIZED)
        # Mock gateways capture inline; real PSPs authorize first.
        payment.status = transition(payment.status, PaymentStatus.CAPTURED)
        payment.gateway = gateway.name
        payment.gateway_ref = result.ref
        await record(session, payment.id, PaymentEventType.GATEWAY_ATTEMPT, {
            "gateway": gateway.name, "ref": result.ref, "retries_included": True,
        })
        await record(session, payment.id, PaymentEventType.AUTHORIZED, {"gateway": gateway.name})
        await record(session, payment.id, PaymentEventType.CAPTURED, {"gateway": gateway.name})
        if idempotency_key:
            await complete_idempotency(
                session, idempotency_key, 201,
                _payment_body(payment, idempotency="reserved"),
            )
        return OrchestrationResult(payment=payment, gateway=gateway.name)

    payment.status = transition(payment.status, PaymentStatus.FAILED)
    payment.failure_reason = "all_gateways_unavailable"
    await record(session, payment.id, PaymentEventType.FAILED, {"attempts": failures})
    if idempotency_key:
        await complete_idempotency(
            session, idempotency_key, 503,
            {"status": "failed", "reason": "all_gateways_unavailable", "attempts": failures},
        )
    raise GatewayUnavailable(f"all gateways unavailable: {failures}")


async def refund_payment(
    session: AsyncSession,
    payment: Payment,
    registry: GatewayRegistry,
    idempotency_key: str | None,
) -> Payment:
    assert payment.gateway and payment.gateway_ref
    gateway = registry.get(payment.gateway)
    breaker = registry.breaker(gateway.name)
    if not await breaker.allow():
        raise GatewayUnavailable(f"gateway {gateway.name} circuit open")
    try:
        result = await with_retry(
            lambda: gateway.refund(
                payment.gateway_ref, payment.amount,
                idempotency_key or f"refund-{payment.id}",
            )
        )
    except GatewayError as exc:
        await breaker.record_failure()
        raise GatewayUnavailable(str(exc)) from exc
    await breaker.record_success()
    payment.status = transition(payment.status, PaymentStatus.REFUNDED)
    await record(session, payment.id, PaymentEventType.REFUNDED, {
        "gateway": gateway.name, "refund_ref": result.ref,
    })
    return payment


def _payment_body(payment: Payment, idempotency: str) -> dict:
    return {
        "id": str(payment.id),
        "merchant_ref": payment.merchant_ref,
        "amount": str(payment.amount),
        "currency": payment.currency,
        "status": payment.status,
        "gateway": payment.gateway,
        "gateway_ref": payment.gateway_ref,
        "idempotency": idempotency,
    }
