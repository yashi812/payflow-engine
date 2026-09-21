from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # Infrastructure
    database_url: str = "postgresql+asyncpg://payflow:payflow@localhost:5432/payflow"
    redis_url: str = "redis://localhost:6379/0"
    # Empty string disables Kafka: webhook events are processed inline instead.
    kafka_bootstrap_servers: str = ""
    kafka_webhook_topic: str = "payflow.webhooks"
    kafka_consumer_group: str = "payflow-processor"

    # Security
    # HMAC secret shared with the PSP for webhook signature verification.
    webhook_hmac_secret: str = "dev-webhook-secret-change-me"
    api_key: str = "dev-admin-api-key"

    # Circuit breaker defaults
    breaker_failure_threshold: int = 5
    breaker_reset_timeout_s: float = 30.0
    breaker_half_open_max: int = 3

    # Retry policy (only ever applied to idempotent gateway operations)
    retry_max_attempts: int = 3
    retry_base_delay_s: float = 0.2
    retry_max_delay_s: float = 2.0


@lru_cache
def get_settings() -> Settings:
    return Settings()
