#!/usr/bin/env python3
"""End-to-end chaos demo against a running PayFlow instance.

Shows the full failure-handling story in order:
  1. healthy traffic
  2. degrade the primary gateway (timeouts) -> retries absorb it
  3. keep degrading -> circuit opens -> automatic failover to the backup
  4. recover -> half-open probes -> breaker closes
  5. run reconciliation and print the findings

Usage:
    python scripts/demo.py --base-url http://localhost:8000
"""

import argparse
import asyncio
import uuid

import httpx


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--api-key", default="dev-admin-api-key")
    args = parser.parse_args()

    base = args.base_url.rstrip("/")
    admin = {"X-API-Key": args.api_key}

    async with httpx.AsyncClient(base_url=base, timeout=30.0) as client:
        def log(step: str, detail: str = "") -> None:
            print(f"\n=== {step} ==={(' ' + detail) if detail else ''}")

        async def send_payment(label: str) -> dict:
            resp = await client.post(
                "/v1/payments",
                json={"merchant_ref": f"demo-{label}-{uuid.uuid4().hex[:6]}",
                      "amount": "42.00", "currency": "USD"},
                headers={"Idempotency-Key": str(uuid.uuid4())},
            )
            body = resp.json()
            print(f"  [{label}] HTTP {resp.status_code} status={body.get('status')} "
                  f"gateway={body.get('gateway')}")
            return body

        # 1. Healthy baseline
        log("1. Healthy baseline")
        for i in range(3):
            await send_payment(f"healthy{i}")

        # 2. Degrade the primary: timeouts -> retries, then failover
        log("2. Degrading primary gateway (80% timeouts)")
        await client.post("/admin/gateways/gateway-primary/chaos",
                          json={"timeout_rate": 0.8}, headers=admin)
        for i in range(3):
            await send_payment(f"degraded{i}")

        # 3. Full outage of primary -> circuit opens, backup serves
        log("3. Full primary outage (breaker should open)")
        await client.post("/admin/gateways/gateway-primary/chaos",
                          json={"timeout_rate": 1.0, "refusal_rate": 0.0}, headers=admin)
        for i in range(6):
            await send_payment(f"outage{i}")
        health = (await client.get("/health")).json()
        print(f"  health: {health}")

        # 4. Recover the primary
        log("4. Recovering primary gateway")
        await client.post("/admin/gateways/gateway-primary/chaos",
                          json={"timeout_rate": 0.0, "refusal_rate": 0.0}, headers=admin)
        for i in range(3):
            await send_payment(f"recovered{i}")
        health = (await client.get("/health")).json()
        print(f"  health: {health}")

        # 5. Idempotency proof: same key twice -> one charge
        log("5. Idempotent replay (same key twice)")
        key = str(uuid.uuid4())
        payload = {"merchant_ref": "demo-replay", "amount": "7.00", "currency": "USD"}
        r1 = await client.post("/v1/payments", json=payload, headers={"Idempotency-Key": key})
        r2 = await client.post("/v1/payments", json=payload, headers={"Idempotency-Key": key})
        print(f"  first:  {r1.json().get('id')} gateway={r1.json().get('gateway')}")
        print(f"  replay: {r2.json().get('id')} gateway={r2.json().get('gateway')} "
              f"(same payment, no double charge)")

        # 6. Reconciliation report
        log("6. Reconciliation report")
        report = (await client.post("/admin/reconciliation/run", headers=admin)).json()
        print(f"  checked={report['transactions_checked']} findings={report['finding_count']}")
        for finding in report["findings"][:10]:
            print(f"  - {finding['type']} {finding['ref']}: {finding['detail']}")

        print("\nDemo complete.")


if __name__ == "__main__":
    asyncio.run(main())
