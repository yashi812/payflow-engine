# PayFlow — Fault-Tolerant Payment Orchestration Engine

A production-shaped payment orchestration backend built to survive the four
things that actually break payment systems: **duplicate requests**, **gateway
timeouts**, **asynchronous state changes**, and **unreliable webhook
delivery** — with automated reconciliation to catch whatever slips through.

Stack: **Python 3.12 · FastAPI · PostgreSQL · Redis · Kafka**

```
                        ┌────────────────────────────────────────────────┐
                        │                  PayFlow API                   │
  merchant ──POST──────▶│  Idempotency ──▶ Orchestrator ──▶ State machine │
                        │   (DB unique     (safe retries,     (legal       │
                        │    key, exact     failover)          transitions │
                        │    replay)                           only)      │
                        └───────┬───────────────┬───────────────┬────────┘
                                │               │               │
                        ┌───────▼──────┐ ┌──────▼───────┐ ┌─────▼─────────┐
                        │  PostgreSQL  │ │    Redis     │ │    Kafka      │
                        │ payments +   │ │ circuit      │ │ webhook topic │
                        │ append-only  │ │ breakers     │ │ (dedup'd      │
                        │ ledger       │ │ per gateway  │ │  events)      │
                        └──────────────┘ └──────────────┘ └──────┬────────┘
                                                                 ▼
                                                   idempotent event consumer
```

## The four failure classes and how they're handled

| Failure class | Control | Where |
|---|---|---|
| Duplicate requests | DB-level idempotency reservation (`ON CONFLICT DO NOTHING` on the key), request fingerprint check (422 on mismatch), exact stored-response replay | `payflow/idempotency.py`, `payflow/api/payments.py` |
| Gateway timeouts | Safe retries with exponential backoff + full jitter — only ever with the payment's idempotency key forwarded, so a retry can never double-charge; hard refusals are never retried | `payflow/retry.py`, `payflow/orchestrator.py` |
| Provider degradation | Per-gateway circuit breaker (closed → open → half-open with bounded probes) in Redis, priority-ordered failover across gateways, gateway health surfaced on `/health` | `payflow/circuit_breaker.py`, `payflow/gateways/registry.py` |
| Unreliable webhooks | HMAC signature verification, at-least-once-safe dedup on the `(provider, event_id)` unique index, Kafka hand-off with post-apply offset commit, stale/unknown events routed to the ledger instead of crashing | `payflow/webhooks/` |

Plus **automated reconciliation** (`payflow/reconciliation/engine.py`): every
day's settlement report is diffed against the ledger and discrepancies are
classified as `duplicate_event`, `missing_transaction`, `status_mismatch`,
`amount_mismatch`, or `unsettled_capture`.

Correctness invariants:

- **No status change outside the state machine.** All lifecycle writes go
  through `transition()`; illegal transitions raise, same-status events are
  idempotent no-ops. Terminal states (`failed`, `refunded`, `cancelled`) are
  absorbing.
- **Append-only ledger.** Every attempt, failure, webhook, and correction is
  written to `payment_events` — reconciliation audits this, not memory.
- **Idempotency store is the database**, not Redis: losing a cache must never
  mean charging twice.

## Run it

```bash
docker compose up --build          # postgres + redis + kafka + payflow
# API on http://localhost:8000  (docs at /docs)
```

Then run the guided chaos demo (degrades gateways, trips breakers, fails
over, recovers, replays an idempotent request, prints a reconciliation
report):

```bash
pip install httpx
python scripts/demo.py --base-url http://localhost:8000
```

Load test:

```bash
pip install locust
locust -f loadtest/locustfile.py --headless -u 50 -r 10 --host http://localhost:8000
```

## API surface

| Method | Path | Purpose |
|---|---|---|
| POST | `/v1/payments` | Create a payment (send `Idempotency-Key`; replays return the original payment, never a second charge) |
| GET | `/v1/payments/{id}` | Payment status |
| GET | `/v1/payments/{id}/events` | Full ledger trail for one payment |
| POST | `/v1/payments/{id}/refund` | Refund (idempotent) |
| POST | `/webhooks/{provider}` | PSP callback receiver (HMAC `X-Signature` header) |
| GET | `/health` | Liveness + per-gateway breaker state |
| GET | `/admin/gateways` | Breaker + chaos config per gateway (`X-API-Key` required) |
| POST | `/admin/gateways/{name}/chaos` | Inject failures: `{timeout_rate, refusal_rate, latency_ms_min/max}` |
| POST | `/admin/reconciliation/run?day=YYYY-MM-DD` | Run reconciliation, get classified findings |
| GET | `/admin/payments/{id}/audit` | Webhook audit trail for a payment |

## Tests

```bash
pip install -e ".[dev]"
pytest   # state machine, circuit breaker, retry policy, reconciliation
         # classification, webhook signatures, gateway idempotency
```

The unit tests deliberately need no live infrastructure: the circuit breaker
runs against a fake Redis, and reconciliation classification is a pure
function over (settlement rows, local payments).

## Configuration

See `.env.example`. Notable: `KAFKA_BOOTSTRAP_SERVERS=""` disables Kafka —
webhook events are then applied inline on the request path (same processor
code), which keeps local development one-process simple.
