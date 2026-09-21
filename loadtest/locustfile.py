"""Locust load + failure test for PayFlow.

Runs the happy path under load; combine with the chaos demo script to
degrade a gateway mid-run and observe breaker/failover behavior:

    locust -f loadtest/locustfile.py --headless -u 50 -r 10 --host http://localhost:8000
"""

import os
import uuid

from locust import HttpUser, between, task

API_KEY = os.environ.get("API_KEY", "dev-admin-api-key")


class PaymentUser(HttpUser):
    wait_time = between(0.1, 0.5)

    @task(8)
    def create_payment(self):
        self.client.post(
            "/v1/payments",
            json={
                "merchant_ref": f"order-{uuid.uuid4().hex[:10]}",
                "amount": "19.99",
                "currency": "USD",
            },
            headers={"Idempotency-Key": str(uuid.uuid4())},
            name="POST /v1/payments [new]",
        )

    @task(2)
    def replay_payment(self):
        # Fixed key: measures the idempotent-replay path, which must be cheap.
        self.client.post(
            "/v1/payments",
            json={"merchant_ref": "replay-order", "amount": "5.00", "currency": "USD"},
            headers={"Idempotency-Key": "locust-fixed-replay-key"},
            name="POST /v1/payments [replay]",
        )

    @task(1)
    def health(self):
        self.client.get("/health", name="GET /health")
