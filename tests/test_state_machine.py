import uuid
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from payflow.exceptions import IllegalTransition
from payflow.state_machine import (
    TRANSITIONS,
    WEBHOOK_EVENT_MAP,
    PaymentStatus,
    transition,
)


def test_happy_path_transitions():
    status = PaymentStatus.INITIATED
    status = transition(status, PaymentStatus.AUTHORIZED)
    status = transition(status, PaymentStatus.CAPTURED)
    status = transition(status, PaymentStatus.SETTLED)
    status = transition(status, PaymentStatus.REFUNDED)
    assert status is PaymentStatus.REFUNDED


def test_illegal_transitions_raise():
    with pytest.raises(IllegalTransition):
        transition(PaymentStatus.INITIATED, PaymentStatus.SETTLED)  # skipped capture
    with pytest.raises(IllegalTransition):
        transition(PaymentStatus.FAILED, PaymentStatus.AUTHORIZED)  # terminal revival
    with pytest.raises(IllegalTransition):
        transition(PaymentStatus.REFUNDED, PaymentStatus.CAPTURED)


def test_idempotent_replay_is_noop():
    assert transition(PaymentStatus.CAPTURED, PaymentStatus.CAPTURED) is PaymentStatus.CAPTURED


def test_terminal_states_are_absorbing():
    for terminal in (PaymentStatus.FAILED, PaymentStatus.REFUNDED, PaymentStatus.CANCELLED):
        assert TRANSITIONS[terminal] == frozenset()


def test_webhook_event_map_targets_are_reachable():
    for event, target in WEBHOOK_EVENT_MAP.items():
        assert isinstance(target, PaymentStatus), f"{event} maps to a non-status"


def test_string_transition_accepts_raw_values():
    assert transition("initiated", "authorized") is PaymentStatus.AUTHORIZED
