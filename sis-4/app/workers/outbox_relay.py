import asyncio
import json
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from aiokafka import AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from sqlalchemy import func, select

from app.config import settings
from app.database.db import Session, dispose
from app.database.models import OutboxEvent

BATCH_SIZE = 100
log = logging.getLogger("outbox-relay")


class KafkaUnavailable(Exception):
    pass


async def ensure_topic() -> None:
    admin = AIOKafkaAdminClient(bootstrap_servers=settings.kafka_bootstrap)
    await admin.start()
    try:
        if settings.kafka_topic not in await admin.list_topics():
            await admin.create_topics([NewTopic(settings.kafka_topic, settings.kafka_partitions, 1)])
    finally:
        await admin.close()


def new_producer() -> AIOKafkaProducer:
    return AIOKafkaProducer(bootstrap_servers=settings.kafka_bootstrap, enable_idempotence=True)


async def relay_batch(producer: AIOKafkaProducer) -> int:
    """Publish pending outbox events to Kafka, then mark them processed in the same transaction.

    At-least-once: a crash after the send and before COMMIT sends the batch again.
    The consumer is idempotent (DEL key, index/delete by id), so a duplicate is harmless.
    """
    async with Session() as session, session.begin():
        events = (
            await session.scalars(
                select(OutboxEvent)
                .where(OutboxEvent.processed_at.is_(None))
                .order_by(OutboxEvent.id)
                .limit(BATCH_SIZE)
                .with_for_update(skip_locked=True)
            )
        ).all()
        if events:
            async with asyncio.timeout(settings.kafka_timeout):
                sent = [
                    await producer.send(
                        settings.kafka_topic,
                        key=str(event.product_id).encode(),
                        value=json.dumps({
                            "id": event.id,
                            "type": event.event_type,
                            "product_id": event.product_id,
                            "payload": event.payload,
                        }).encode(),
                    )
                    for event in events
                ]
                await asyncio.gather(*sent)
        for event in events:
            event.processed_at = func.now()
    return len(events)


@asynccontextmanager
async def _kafka_deadline() -> AsyncIterator[None]:
    try:
        async with asyncio.timeout(settings.kafka_timeout):
            yield
    except TimeoutError as exc:
        raise KafkaUnavailable(f"no ack from Kafka in {settings.kafka_timeout} s") from exc


async def run() -> None:
    await ensure_topic()
    producer = new_producer()
    await producer.start()
    try:
        while True:
            try:
                relayed = await relay_batch(producer)
            except Exception:
                log.exception("relay batch failed, events stay in outbox, retrying")
                relayed = 0
            if not relayed:
                await asyncio.sleep(settings.outbox_poll_interval)
    finally:
        await producer.stop()
        await dispose()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    asyncio.run(run())
