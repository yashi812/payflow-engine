"""Automated reconciliation: compare PayFlow's ledger against each PSP's
settlement report and classify every discrepancy.

Findings:
  - duplicate_event      PSP saw the same transaction more than once
  - missing_transaction  PSP settled a transaction PayFlow has no record of
  - status_mismatch      PSP settled/refunded; PayFlow's state disagrees
  - amount_mismatch      settled amount differs from the captured amount
  - unsettled_capture    captured locally, never appeared in settlement

The report is what turns "why does our number differ from the PSP's" from
a manual spreadsheet investigation into a query.
"""

import enum
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from payflow.gateways.base import GatewayClient
from payflow.gateways.registry import GatewayRegistry
from payflow.models import Payment
from payflow.state_machine import PaymentStatus


class FindingType(str, enum.Enum):
    DUPLICATE_EVENT = "duplicate_event"
    MISSING_TRANSACTION = "missing_transaction"
    STATUS_MISMATCH = "status_mismatch"
    AMOUNT_MISMATCH = "amount_mismatch"
    UNSETTLED_CAPTURE = "unsettled_capture"


@dataclass
class Finding:
    type: FindingType
    gateway: str
    ref: str
    detail: str


@dataclass
class ReconciliationReport:
    day: date
    findings: list[Finding] = field(default_factory=list)
    transactions_checked: int = 0

    def to_dict(self) -> dict:
        return {
            "day": self.day.isoformat(),
            "transactions_checked": self.transactions_checked,
            "finding_count": len(self.findings),
            "findings": [
                {"type": f.type.value, "gateway": f.gateway, "ref": f.ref, "detail": f.detail}
                for f in self.findings
            ],
        }


async def reconcile_day(
    session: AsyncSession, registry: GatewayRegistry, day: date
) -> ReconciliationReport:
    report = ReconciliationReport(day=day)
    for gateway in registry.ordered():
        rows = gateway.settlement_report(day)
        local = (
            await session.execute(select(Payment).where(Payment.gateway == gateway.name))
        ).scalars().all()
        findings, checked = classify(gateway.name, rows, local)
        report.findings.extend(findings)
        report.transactions_checked += checked
    return report


def classify(
    gateway_name: str, rows: list, local: list[Payment]
) -> tuple[list[Finding], int]:
    """Pure comparison of a PSP settlement report against local payments."""
    findings: list[Finding] = []
    by_ref = {p.gateway_ref: p for p in local if p.gateway_ref}
    checked = 0

    seen_refs: set[str] = set()
    for row in rows:
        checked += 1
        if row.ref in seen_refs:
            findings.append(
                Finding(FindingType.DUPLICATE_EVENT, gateway_name, row.ref,
                        "transaction appears more than once in the settlement report")
            )
            continue
        seen_refs.add(row.ref)

        payment = by_ref.get(row.ref)
        if payment is None:
            findings.append(
                Finding(FindingType.MISSING_TRANSACTION, gateway_name, row.ref,
                        f"PSP reports {row.status} but PayFlow has no such payment")
            )
            continue

        if row.amount != payment.amount and row.amount != Decimal("0"):
            findings.append(
                Finding(FindingType.AMOUNT_MISMATCH, gateway_name, row.ref,
                        f"PSP amount {row.amount} != captured {payment.amount}")
            )

        expected_status = {
            "settled": PaymentStatus.SETTLED,
            "refunded": PaymentStatus.REFUNDED,
            "failed": PaymentStatus.FAILED,
        }.get(row.status)
        if expected_status and PaymentStatus(payment.status) not in _compatible(expected_status):
            findings.append(
                Finding(FindingType.STATUS_MISMATCH, gateway_name, row.ref,
                        f"PSP status {row.status} vs PayFlow status {payment.status}")
            )

    # Captured locally but absent from the PSP settlement report.
    for ref, payment in by_ref.items():
        if ref not in seen_refs and PaymentStatus(payment.status) == PaymentStatus.CAPTURED:
            findings.append(
                Finding(FindingType.UNSETTLED_CAPTURE, gateway_name, ref,
                        "captured in PayFlow but missing from the settlement report")
            )
    return findings, checked


def _compatible(expected: PaymentStatus) -> set[PaymentStatus]:
    """Statuses that satisfy a PSP expectation (allows in-flight lag)."""
    if expected is PaymentStatus.SETTLED:
        return {PaymentStatus.SETTLED, PaymentStatus.CAPTURED}
    return {expected}
