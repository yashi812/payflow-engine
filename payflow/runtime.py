"""Process-wide runtime state (redis, gateway registry, Kafka producer)."""

import redis.asyncio as redis

from payflow.gateways.registry import GatewayRegistry, build_default_registry


class Runtime:
    def __init__(self) -> None:
        self.redis: redis.Redis | None = None
        self.registry: GatewayRegistry | None = None
        self.producer = None
        self.consumer_task: object | None = None

    async def startup(self) -> None:
        from payflow.config import get_settings

        settings = get_settings()
        self.redis = redis.from_url(settings.redis_url, decode_responses=True)
        await self.redis.ping()
        self.registry = build_default_registry(self.redis)
        from payflow.webhooks.kafka import create_producer

        self.producer = await create_producer()

    async def shutdown(self) -> None:
        if self.producer is not None:
            await self.producer.stop()
            self.producer = None
        if self.consumer_task is not None:
            self.consumer_task.cancel()  # type: ignore[attr-defined]
            self.consumer_task = None
        if self.redis is not None:
            await self.redis.aclose()
            self.redis = None
        self.registry = None


_runtime = Runtime()


def get_runtime() -> Runtime:
    return _runtime
