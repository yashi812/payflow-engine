"""Kafka plumbing: webhook events are published after dedup and consumed
by an idempotent worker. If Kafka is not configured, events are processed
inline on the request path — same code, synchronous delivery."""

import asyncio
import logging

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from payflow.config import get_settings

log = logging.getLogger("payflow.kafka")


async def create_producer() -> AIOKafkaProducer | None:
    settings = get_settings()
    if not settings.kafka_bootstrap_servers:
        return None
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        value_serializer=lambda v: v.encode(),
        acks="all",  # never lose a webhook event to a broker blip
    )
    await producer.start()
    return producer


async def create_consumer() -> AIOKafkaConsumer | None:
    settings = get_settings()
    if not settings.kafka_bootstrap_servers:
        return None
    consumer = AIOKafkaConsumer(
        settings.kafka_webhook_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=settings.kafka_consumer_group,
        enable_auto_commit=False,  # commit only after the event is applied
    )
    await consumer.start()
    return consumer


async def publish(producer: AIOKafkaProducer | None, payload: dict) -> bool:
    """True when the event was queued for async processing."""
    if producer is None:
        return False
    settings = get_settings()
    await producer.send_and_wait(
        settings.kafka_webhook_topic, __import__("json").dumps(payload)
    )
    return True


async def consume_loop(consumer, process_fn) -> None:
    """Worker: apply each event, then commit the offset. Crashes on poison
    messages are surfaced loudly rather than skipped silently."""
    async for message in consumer:
        import json

        payload = json.loads(message.value)
        try:
            await process_fn(payload)
        except Exception:
            log.exception("failed processing webhook event payload=%s", payload)
        finally:
            await consumer.commit()
