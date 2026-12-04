import asyncio
import json
import logging
from typing import Any

from aiokafka import AIOKafkaConsumer

from app.cache import cache
from app.config import settings
from app.services.search import FakeSearchIndex

DELETED = "product.deleted"
log = logging.getLogger("event-consumer")


def new_consumer(group_id: str = settings.kafka_group) -> AIOKafkaConsumer:
    return AIOKafkaConsumer(
        settings.kafka_topic,
        bootstrap_servers=settings.kafka_bootstrap,
        group_id=group_id,
        enable_auto_commit=False, 
        auto_offset_reset="earliest",
    )


async def handle(event: dict[str, Any], search: FakeSearchIndex) -> None:
    await cache.delete_or_raise(event["product_id"])
    if event["type"] == DELETED:
        await search.delete(event["product_id"])
    else:
        await search.index(event["payload"])


async def consume_batch(consumer: AIOKafkaConsumer, search: FakeSearchIndex) -> int:
    handled = 0
    for tp, messages in (await consumer.getmany(timeout_ms=1000, max_records=500)).items():
        done = messages[0].offset
        try:
            for message in messages:
                await handle(json.loads(message.value), search)
                done = message.offset + 1
        except Exception:
            log.exception("event at %s offset %s failed, will retry", tp, done)
            consumer.seek(tp, done)
        if done > messages[0].offset:
            await consumer.commit({tp: done})
            handled += done - messages[0].offset
    return handled


async def run() -> None:
    search = FakeSearchIndex()
    consumer = new_consumer()
    await consumer.start()
    try:
        while True:
            if not await consume_batch(consumer, search):
                await asyncio.sleep(settings.outbox_poll_interval)
    finally:
        await consumer.stop()
        await cache.client.aclose()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    asyncio.run(run())
