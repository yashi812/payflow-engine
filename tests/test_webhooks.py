import hashlib
import hmac

import pytest

from payflow.exceptions import WebhookSignatureError
from payflow.webhooks.processor import WebhookEvent, verify_signature

SECRET = "test-secret"
BODY = b'{"event_id":"evt_1","payment_ref":"gw-1","type":"payment_settled","amount":"10.00"}'


def sign(body: bytes, secret: str = SECRET) -> str:
    return hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()


def test_valid_signature_passes():
    verify_signature(SECRET, BODY, sign(BODY))


def test_missing_signature_rejected():
    with pytest.raises(WebhookSignatureError):
        verify_signature(SECRET, BODY, None)


def test_tampered_body_rejected():
    tampered = BODY + b" "
    with pytest.raises(WebhookSignatureError):
        verify_signature(SECRET, tampered, sign(BODY))


def test_wrong_secret_rejected():
    with pytest.raises(WebhookSignatureError):
        verify_signature("other-secret", BODY, sign(BODY, SECRET))


def test_uppercase_signature_header_accepted():
    verify_signature(SECRET, BODY, sign(BODY).upper())


def test_event_validation():
    event = WebhookEvent.model_validate_json(BODY)
    assert event.event_id == "evt_1"
    assert event.type == "payment_settled"
