import random
from collections.abc import Awaitable
from typing import TypeVar

import redis.asyncio as redis
from redis.exceptions import RedisError

from app.config import settings
from app.resilience import CircuitBreaker


T = TypeVar("T")

MISSING = ""

client = redis.from_url(
    settings.redis_url,
    decode_responses=True,
    socket_timeout=settings.redis_timeout,
    socket_connect_timeout=settings.redis_timeout,
)


CATEGORIES_KEY = "categories"

# Redis down costs a 10 ms timeout per call; with the circuit open the cache is skipped at once.
breaker = CircuitBreaker("redis", settings.breaker_threshold, settings.breaker_reset)


def _key(product_id: int) -> str:
    return f"product:{product_id}"


def _stale_key(product_id: int) -> str:
    return f"stale:product:{product_id}"


async def _safe(command: Awaitable[T]) -> T | None:
    if not breaker.allow():
        command.close()  # type: ignore[attr-defined]  # a coroutine that is never awaited
        return None
    try:
        result = await command
    except RedisError:
        breaker.failure()
        return None
    breaker.success()
    return result


async def get(product_id: int) -> str | None:
    if not settings.cache_enabled:
        return None
    return await _safe(client.get(_key(product_id)))


async def put(product_id: int, value: str) -> None:
    if not settings.cache_enabled:
        return
    ttl = settings.cache_ttl + random.randint(0, settings.cache_ttl // 5)
    # the stale copy lives longer and is read only when the database is down
    pipe = client.pipeline(transaction=False)
    pipe.set(_key(product_id), value, ex=ttl)
    pipe.set(_stale_key(product_id), value, ex=settings.stale_ttl)
    await _safe(pipe.execute())


async def get_stale(product_id: int) -> str | None:
    if not settings.cache_enabled:
        return None
    return await _safe(client.get(_stale_key(product_id)))


async def put_missing(product_id: int) -> None:
    if not settings.cache_enabled:
        return
    await _safe(client.set(_key(product_id), MISSING, ex=settings.cachne_not_ttl))


async def delete(product_id: int) -> None:
    await _safe(client.delete(_key(product_id), _stale_key(product_id)))


async def delete_or_raise(product_id: int) -> None:
    await client.delete(_key(product_id), _stale_key(product_id))


async def get_categories() -> str | None:
    if not settings.cache_enabled:
        return None
    return await _safe(client.get(CATEGORIES_KEY))


async def put_categories(value: str) -> None:
    if not settings.cache_enabled:
        return
    await _safe(client.set(CATEGORIES_KEY, value, ex=settings.categories_ttl))
