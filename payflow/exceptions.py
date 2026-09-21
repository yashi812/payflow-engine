class PayFlowError(Exception):
    """Base class for PayFlow errors."""


class IllegalTransition(PayFlowError):
    """Attempted an illegal payment state-machine transition."""

    def __init__(self, current: str, target: str):
        self.current = current
        self.target = target
        super().__init__(f"illegal payment transition: {current} -> {target}")


class IdempotencyConflict(PayFlowError):
    """Same idempotency key replayed with a different request body."""


class InFlightRequest(PayFlowError):
    """Identical idempotent request is still being processed upstream."""


class GatewayError(PayFlowError):
    """Base class for gateway-side failures."""


class GatewayTimeout(GatewayError):
    """Gateway did not respond in time; outcome unknown until reconciled."""


class GatewayRefused(GatewayError):
    """Gateway explicitly rejected the operation (non-retryable)."""


class GatewayUnavailable(GatewayError):
    """No gateway could accept the payment."""


class WebhookSignatureError(PayFlowError):
    """Webhook HMAC signature verification failed."""
