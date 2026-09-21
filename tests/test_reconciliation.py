"""Pure-logic reconciliation tests (no database required)."""

from dataclasses import dataclass
from decimal import Decimal

from payflow.reconciliation.engine import FindingType, classify
from payflow.state_machine import PaymentStatus


@dataclass
class FakePayment:
    gateway_ref: str
    amount: Decimal
    status: PaymentStatus


def test_clean_report_has_no_findings():
    rows = [SimpleRow("ref-1", Decimal("10.00"), "settled", 0)]
    local = [FakePayment("ref-1", Decimal("10.00"), PaymentStatus.SETTLED)]
    findings, checked = classify("gw", rows, local)
    assert findings == []
    assert checked == 1


@dataclass
class SimpleRow:
    ref: str
    amount: Decimal
    status: str
    duplicates: int


def test_missing_transaction_detected():
    rows = [SimpleRow("ghost", Decimal("5.00"), "settled", 0)]
    findings, _ = classify("gw", rows, [])
    assert [f.type for f in findings] == [FindingType.MISSING_TRANSACTION]


def test_amount_mismatch_detected():
    rows = [SimpleRow("ref-1", Decimal("12.50"), "settled", 0)]
    local = [FakePayment("ref-1", Decimal("10.00"), PaymentStatus.SETTLED)]
    findings, _ = classify("gw", rows, local)
    assert [f.type for f in findings] == [FindingType.AMOUNT_MISMATCH]


def test_status_mismatch_detected():
    rows = [SimpleRow("ref-1", Decimal("10.00"), "refunded", 0)]
    local = [FakePayment("ref-1", Decimal("10.00"), PaymentStatus.SETTLED)]
    findings, _ = classify("gw", rows, local)
    assert [f.type for f in findings] == [FindingType.STATUS_MISMATCH]


def test_duplicate_report_rows_detected_once():
    rows = [
        SimpleRow("ref-1", Decimal("10.00"), "settled", 1),
        SimpleRow("ref-1", Decimal("10.00"), "settled", 1),
    ]
    local = [FakePayment("ref-1", Decimal("10.00"), PaymentStatus.SETTLED)]
    findings, checked = classify("gw", rows, local)
    assert [f.type for f in findings] == [FindingType.DUPLICATE_EVENT]
    assert checked == 2


def test_unsettled_capture_detected():
    rows = []
    local = [FakePayment("ref-1", Decimal("10.00"), PaymentStatus.CAPTURED)]
    findings, _ = classify("gw", rows, local)
    assert [f.type for f in findings] == [FindingType.UNSETTLED_CAPTURE]


def test_capture_in_flight_is_not_a_mismatch():
    rows = [SimpleRow("ref-1", Decimal("10.00"), "settled", 0)]
    local = [FakePayment("ref-1", Decimal("10.00"), PaymentStatus.CAPTURED)]
    findings, _ = classify("gw", rows, local)
    assert findings == []
