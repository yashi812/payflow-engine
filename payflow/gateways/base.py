"""Gateway client abstraction."""

import abc
from dataclasses import dataclass
from datetime import date
from decimal import Decimal


@dataclass
class ChargeRequest:
    payment_id: str
    idempotency_key: str
    amount: Decimal
    currency: str
    merchant_ref: str


@dataclass
class GatewayResult:
    ref: str
    status: str  # "authorized" | "captured"
    raw: dict


@dataclass
class SettlementRow:
    """One line of a gateway settlement report (PSP's view of the day)."""

    ref: str
    amount: Decimal
    currency: str
    status: str  # "settled" | "refunded" | "failed"
    duplicates: int = 0  # how many extra times the PSP saw this transaction


class GatewayClient(abc.ABC):
    name: str

    @abc.abstractmethod
    async def charge(self, request: ChargeRequest) -> GatewayResult: ...

    @abc.abstractmethod
    async def refund(self, gateway_ref: str, amount: Decimal, idempotency_key: str) -> GatewayResult: ...

    @abc.abstractmethod
    def settlement_report(self, day: date) -> list[SettlementRow]: ...
