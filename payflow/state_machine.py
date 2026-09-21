"""Payment state machine.

Every status change on a payment MUST go through `transition()`. The map is
the single source of truth for what the engine considers a legal lifecycle,
which is what keeps webhook consumers and retry paths from corrupting state.
"""

from enum import StrEnum

from payflow.exceptions import IllegalTransition


class PaymentStatus(StrEnum):
    INITIATED = "initiated"
    AUTHORIZED = "authorized"
    CAPTURED = "captured"
    SETTLED = "settled"
    FAILED = "failed"
    REFUNDED = "refunded"
    CANCELLED = "cancelled"


class PaymentEventType(StrEnum):
    CREATED = "payment.created"
    AUTHORIZED = "payment.authorized"
    CAPTURED = "payment.captured"
    SETTLED = "payment.settled"
    FAILED = "payment.failed"
    REFUNDED = "payment.refunded"
    CANCELLED = "payment.cancelled"
    GATEWAY_ATTEMPT = "gateway.attempt"
    GATEWAY_FAILURE = "gateway.failure"
    WEBHOOK_RECEIVED = "webhook.received"
    RECONCILIATION = "reconciliation.correction"


# Legal lifecycle transitions. Terminal states map to nothing.
TRANSITIONS: dict[PaymentStatus, frozenset[PaymentStatus]] = {
    PaymentStatus.INITIATED: frozenset(
        {PaymentStatus.AUTHORIZED, PaymentStatus.FAILED, PaymentStatus.CANCELLED}
    ),
    PaymentStatus.AUTHORIZED: frozenset(
        {PaymentStatus.CAPTURED, PaymentStatus.FAILED, PaymentStatus.CANCELLED}
    ),
    PaymentStatus.CAPTURED: frozenset({PaymentStatus.SETTLED, PaymentStatus.REFUNDED}),
    PaymentStatus.SETTLED: frozenset({PaymentStatus.REFUNDED}),
    PaymentStatus.FAILED: frozenset(),
    PaymentStatus.REFUNDED: frozenset(),
    PaymentStatus.CANCELLED: frozenset(),
}

# Webhook event types emitted by a PSP mapped to target statuses.
WEBHOOK_EVENT_MAP: dict[str, PaymentStatus] = {
    "payment_authorized": PaymentStatus.AUTHORIZED,
    "payment_captured": PaymentStatus.CAPTURED,
    "payment_settled": PaymentStatus.SETTLED,
    "payment_failed": PaymentStatus.FAILED,
    "payment_refunded": PaymentStatus.REFUNDED,
}


def transition(current: PaymentStatus | str, target: PaymentStatus | str) -> PaymentStatus:
    """Validate and perform a status transition; returns the target status.

    A transition to the *current* status is treated as a no-op (idempotent
    replay of the same event), not an error.
    """
    current = PaymentStatus(current)
    target = PaymentStatus(target)
    if current is target:
        return target
    if target not in TRANSITIONS[current]:
        raise IllegalTransition(current.value, target.value)
    return target
