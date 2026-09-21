"""FastAPI application factory and lifespan wiring."""

import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI

from payflow.config import get_settings
from payflow.db import dispose_engine, init_engine
from payflow.runtime import get_runtime
from payflow.api import admin, payments, webhooks as webhook_api

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
log = logging.getLogger("payflow")


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_engine()
    runtime = get_runtime()
    await runtime.startup()

    # Kafka-backed webhook processing (optional).
    from payflow.webhooks.kafka import consume_loop, create_consumer
    from payflow.webhooks.processor import WebhookEvent, mark_processed, process_event

    from payflow.db import get_sessionmaker

    async def handle(payload: dict) -> None:
        provider = payload.pop("provider")
        event = WebhookEvent.model_validate(payload)
        sessionmaker = get_sessionmaker()
        async with sessionmaker() as session:
            await process_event(session, provider, event)
            await mark_processed(session, provider, event.event_id)
            await session.commit()

    consumer = await create_consumer()
    if consumer is not None:
        runtime.consumer_task = asyncio.create_task(consume_loop(consumer, handle))
        log.info("kafka webhook consumer started")
    else:
        log.info("kafka disabled: webhook events processed inline")

    yield
    await runtime.shutdown()
    await dispose_engine()


def create_app() -> FastAPI:
    app = FastAPI(
        title="PayFlow",
        description="Fault-tolerant payment orchestration engine",
        version="1.0.0",
        lifespan=lifespan,
    )
    app.include_router(payments.router)
    app.include_router(webhook_api.router)
    app.include_router(admin.router)

    @app.get("/health", tags=["health"])
    async def health() -> dict:
        runtime = get_runtime()
        gateways = await runtime.registry.health() if runtime.registry else []
        degraded = any(g["state"] != "closed" for g in gateways)
        return {"status": "degraded" if degraded else "ok", "gateways": gateways}

    return app


app = create_app()
