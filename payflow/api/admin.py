"""Admin & observability endpoints: gateway/breaker health, chaos controls
for the mock PSPs, and reconciliation report runs.

All admin routes require the X-API-Key header (dev default: dev-admin-api-key).
"""

import uuid
from datetime import date
from typing import Annotated

from fastapi import APIRouter, Depends, Header, HTTPException, Query
from sqlalchemy.ext.asyncio import AsyncSession

from payflow.config import get_settings
from payflow.db import get_session
from payflow.reconciliation.engine import reconcile_day
from payflow.runtime import get_runtime
from payflow.schemas import ChaosUpdate

router = APIRouter(prefix="/admin", tags=["admin"])

SessionDep = Annotated[AsyncSession, Depends(get_session)]


def require_admin(
    x_api_key: Annotated[str | None, Header(alias="X-API-Key")] = None,
) -> None:
    if not x_api_key or x_api_key != get_settings().api_key:
        raise HTTPException(401, "Invalid admin API key")


@router.get("/gateways", dependencies=[Depends(require_admin)])
async def gateway_health() -> dict:
    runtime = get_runtime()
    return {
        "gateways": [
            {
                "name": gw.name,
                "chaos": {
                    "timeout_rate": gw.profile.timeout_rate,
                    "refusal_rate": gw.profile.refusal_rate,
                    "latency_ms": list(gw.profile.latency_ms),
                },
                "breaker": snap,
            }
            for gw, snap in zip(
                runtime.registry.ordered(), await runtime.registry.health(), strict=True
            )
        ]
    }


@router.post("/gateways/{name}/chaos", dependencies=[Depends(require_admin)])
async def set_chaos(name: str, body: ChaosUpdate) -> dict:
    runtime = get_runtime()
    try:
        gateway = runtime.registry.get(name)
    except KeyError:
        raise HTTPException(404, f"Unknown gateway '{name}'")
    latency = None
    if body.latency_ms_min is not None or body.latency_ms_max is not None:
        lo = body.latency_ms_min if body.latency_ms_min is not None else gateway.profile.latency_ms[0]
        hi = body.latency_ms_max if body.latency_ms_max is not None else gateway.profile.latency_ms[1]
        latency = (min(lo, hi), max(lo, hi))
    profile = gateway.set_chaos(
        timeout_rate=body.timeout_rate,
        refusal_rate=body.refusal_rate,
        latency_ms=latency,
    )
    return {
        "gateway": name,
        "chaos": {
            "timeout_rate": profile.timeout_rate,
            "refusal_rate": profile.refusal_rate,
            "latency_ms": list(profile.latency_ms),
        },
    }


@router.post("/reconciliation/run", dependencies=[Depends(require_admin)])
async def run_reconciliation(
    session: SessionDep,
    day: Annotated[date | None, Query()] = None,
) -> dict:
    runtime = get_runtime()
    report = await reconcile_day(session, runtime.registry, day or date.today())
    await session.commit()
    return report.to_dict()


@router.get("/payments/{payment_id}/audit", dependencies=[Depends(require_admin)])
async def audit_trail(payment_id: uuid.UUID, session: SessionDep) -> dict:
    from sqlalchemy import select

    from payflow.models import GatewayEvent, Payment

    payment = (
        await session.execute(select(Payment).where(Payment.id == payment_id))
    ).scalar_one_or_none()
    if payment is None:
        raise HTTPException(404, "Payment not found")
    events = (
        await session.execute(
            select(GatewayEvent).where(GatewayEvent.payment_ref == payment.gateway_ref)
        )
    ).scalars().all() if payment.gateway_ref else []
    return {
        "payment_id": str(payment_id),
        "webhook_events": [
            {
                "provider": e.provider,
                "event_id": e.event_id,
                "type": e.event_type,
                "processed_at": e.processed_at.isoformat() if e.processed_at else None,
            }
            for e in events
        ],
    }
