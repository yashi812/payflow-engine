"""Gateway registry: ordered failover list plus one circuit breaker per
gateway. Order encodes business priority; the orchestrator walks the list
skipping gateways whose breaker is open."""

import redis.asyncio as redis

from payflow.circuit_breaker import BreakerConfig, CircuitBreaker
from payflow.config import get_settings
from payflow.gateways.base import GatewayClient
from payflow.gateways.mock import MockGateway


class GatewayRegistry:
    def __init__(self, gateways: list[GatewayClient], breaker_config: BreakerConfig, redis_client):
        self.gateways = gateways
        self.breaker_config = breaker_config
        self.redis = redis_client
        self._breakers: dict[str, CircuitBreaker] = {
            gw.name: CircuitBreaker(redis_client, gw.name, breaker_config) for gw in gateways
        }

    def ordered(self) -> list[GatewayClient]:
        return list(self.gateways)

    def get(self, name: str) -> GatewayClient:
        for gw in self.gateways:
            if gw.name == name:
                return gw
        raise KeyError(name)

    def breaker(self, name: str) -> CircuitBreaker:
        return self._breakers[name]

    async def health(self) -> list[dict]:
        return [await self._breakers[gw.name].snapshot() for gw in self.gateways]


def build_default_registry(redis_client: redis.Redis) -> GatewayRegistry:
    settings = get_settings()
    breaker_config = BreakerConfig(
        failure_threshold=settings.breaker_failure_threshold,
        reset_timeout_s=settings.breaker_reset_timeout_s,
        half_open_max=settings.breaker_half_open_max,
    )
    gateways: list[GatewayClient] = [
        MockGateway("gateway-primary", seed=42),
        MockGateway("gateway-backup", seed=7),
    ]
    return GatewayRegistry(gateways, breaker_config, redis_client)
