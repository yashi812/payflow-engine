import uuid
from decimal import Decimal

import pytest

from payflow.exceptions import GatewayRefused
from payflow.gateways.base import ChargeRequest
from payflow.gateways.mock import MockGateway


def make_request(key="idem-1"):
    return ChargeRequest(
        payment_id=str(uuid.uuid4()),
        idempotency_key=key,
        amount=Decimal("10.00"),
        currency="USD",
        merchant_ref="order-1",
    )


async def test_charge_success_returns_stable_ref():
    gw = MockGateway("gw", seed=1)
    result = await gw.charge(make_request())
    assert result.status == "captured"
    again = await gw.charge(make_request())  # idempotent replay
    assert again.ref == result.ref


async def test_zero_chaos_never_fails():
    gw = MockGateway("gw", seed=1)
    gw.set_chaos(timeout_rate=0.0, refusal_rate=0.0)
    for _ in range(20):
        result = await gw.charge(make_request(key=str(uuid.uuid4())))
        assert result.status == "captured"


async def test_refusal_raises_gateway_refused():
    gw = MockGateway("gw", seed=3)
    gw.set_chaos(refusal_rate=1.0)
    with pytest.raises(GatewayRefused):
        await gw.charge(make_request(key=str(uuid.uuid4())))
