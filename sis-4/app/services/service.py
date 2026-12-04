import asyncio
import hashlib
import json
import logging
from collections import Counter
from decimal import Decimal
from typing import Any

from pydantic import TypeAdapter
from sqlalchemy import func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.cache import cache
from app.config import settings
from app.resilience import Unavailable
from app.database.db import ReadSession, Session
from app.database.models import Category, IdempotencyKey, OutboxEvent, Product
from app.schemas import CategoryOut, ProductCreate, ProductOut, ProductPage, ProductUpdate

log = logging.getLogger("service")

ACTIVE = "active"
DELETED = "deleted"

CREATED_EVENT = "product.created"
UPDATED_EVENT = "product.updated"
DELETED_EVENT = "product.deleted"

WriteResult = tuple[ProductOut, bool]


class NotFound(Exception):
    pass


class VersionMismatch(Exception):
    pass


class IdempotencyKeyReused(Exception):
    pass


_fault_attempts: Counter[str] = Counter()
_loading: dict[int, asyncio.Task[ProductOut | None]] = {}
CATEGORY_LIST = TypeAdapter(list[CategoryOut])


def inject_fault(fault_id: str | None, fail_times: int) -> None:
    if not settings.fault_injection or not fault_id:
        return
    _fault_attempts[fault_id] += 1
    if _fault_attempts[fault_id] <= fail_times:
        raise Unavailable(f"injected fault {_fault_attempts[fault_id]}/{fail_times}")


async def get_product(product_id: int) -> ProductOut:
    cached = await cache.get(product_id)
    if cached == cache.MISSING:
        raise NotFound
    if cached is not None:
        return ProductOut.model_validate_json(cached)

    # Single-flight: concurrent misses for one id share one DB read instead of a stampede.
    # ponytail: per pod, so N pods still make up to N reads per key; a Redis lock if that ever matters.
    task = _loading.get(product_id)
    if task is None:
        task = asyncio.create_task(_load_product(product_id))
        _loading[product_id] = task
        task.add_done_callback(lambda _: _loading.pop(product_id, None))
    try:
        # shield: a waiter whose deadline ends must not cancel the load for the others
        product = await asyncio.shield(task)
    except Unavailable:
        # Graceful degradation: the database is down, an old card is better than a 503.
        stale = await cache.get_stale(product_id)
        if stale is None:
            raise
        log.warning("database unavailable, served stale product %s", product_id)
        return ProductOut.model_validate_json(stale)
    if product is None:
        raise NotFound
    return product


async def _load_product(product_id: int) -> ProductOut | None:
    async with ReadSession() as session:
        product = await session.get(Product, product_id)
    if product is None or product.status != ACTIVE:
        await cache.put_missing(product_id)
        return None

    result = ProductOut.model_validate(product)
    await cache.put(product_id, result.model_dump_json())
    return result


async def list_products(
    cursor: int = 0,
    limit: int = 20,
    category_id: int | None = None,
    price_min: Decimal | None = None,
    price_max: Decimal | None = None,
    color: str | None = None,
) -> ProductPage:
    query = select(Product).where(Product.status == ACTIVE, Product.id > cursor)
    if category_id is not None:
        query = query.where(Product.category_id == category_id)
    if price_min is not None:
        query = query.where(Product.price >= price_min)
    if price_max is not None:
        query = query.where(Product.price <= price_max)
    if color is not None:
        query = query.where(Product.attributes.contains({"color": color}))
    query = query.order_by(Product.id).limit(limit)

    async with ReadSession() as session:
        items = (await session.scalars(query)).all()
    next_cursor = items[-1].id if len(items) == limit else None
    return ProductPage(items=items, next_cursor=next_cursor)


async def list_categories() -> list[CategoryOut]:
    cached = await cache.get_categories()
    if cached is not None:
        return CATEGORY_LIST.validate_json(cached)

    async with ReadSession() as session:
        rows = (await session.scalars(select(Category).order_by(Category.id))).all()
    result = [CategoryOut.model_validate(row) for row in rows]
    await cache.put_categories(CATEGORY_LIST.dump_json(result).decode())
    return result


async def create_product(data: ProductCreate, key: str) -> WriteResult:
    request_hash = _request_hash("create", None, None, data.model_dump(mode="json"))

    async with Session() as session, session.begin():
        stored = await _claim_key(session, key, request_hash)
        if stored:
            return ProductOut.model_validate(stored.response), True

        product = Product(**data.model_dump())
        session.add(product)
        await session.flush()

        result = ProductOut.model_validate(product)
        await _save_result(session, key, result)
        _publish(session, CREATED_EVENT, result)
    await cache.delete(result.id)
    return result, False


async def update_product(product_id: int, expected_version: int, data: ProductUpdate, key: str) -> WriteResult:
    changes = data.model_dump(exclude_unset=True)
    request_hash = _request_hash(
        "update", product_id, expected_version, data.model_dump(mode="json", exclude_unset=True)
    )

    async with Session() as session, session.begin():
        stored = await _claim_key(session, key, request_hash)
        if stored:
            return ProductOut.model_validate(stored.response), True

        product = await session.scalar(
            update(Product)
            .where(Product.id == product_id, Product.status == ACTIVE, Product.version == expected_version)
            .values(**changes, version=Product.version + 1, updated_at=func.now())
            .returning(Product)
        )
        if product is None:
            raise VersionMismatch if await _is_active(session, product_id) else NotFound

        result = ProductOut.model_validate(product)
        await _save_result(session, key, result)
        _publish(session, UPDATED_EVENT, result)
    await cache.delete(product_id)
    return result, False


async def delete_product(product_id: int) -> None:
    async with Session() as session, session.begin():
        deleted = await session.scalar(
            update(Product)
            .where(Product.id == product_id, Product.status == ACTIVE)
            .values(status=DELETED, version=Product.version + 1, updated_at=func.now())
            .returning(Product.id)
        )
        if deleted is not None:
            session.add(OutboxEvent(product_id=product_id, event_type=DELETED_EVENT, payload={"id": product_id}))
    await cache.delete(product_id)


async def _is_active(session: AsyncSession, product_id: int) -> bool:
    found = await session.scalar(select(Product.id).where(Product.id == product_id, Product.status == ACTIVE))
    return found is not None


def _request_hash(operation: str, product_id: int | None, version: int | None, data: dict[str, Any]) -> str:
    raw = json.dumps([operation, product_id, version, data], sort_keys=True)
    return hashlib.sha256(raw.encode()).hexdigest()


async def _claim_key(session: AsyncSession, key: str, request_hash: str) -> IdempotencyKey | None:
    inserted = await session.scalar(
        insert(IdempotencyKey)
        .values(key=key, request_hash=request_hash)
        .on_conflict_do_nothing()
        .returning(IdempotencyKey.key)
    )
    if inserted:
        return None

    stored = await session.get(IdempotencyKey, key)
    if stored is None or stored.request_hash != request_hash:
        raise IdempotencyKeyReused
    return stored


async def _save_result(session: AsyncSession, key: str, result: ProductOut) -> None:
    await session.execute(
        update(IdempotencyKey)
        .where(IdempotencyKey.key == key)
        .values(response=result.model_dump(mode="json"))
    )


def _publish(session: AsyncSession, event_type: str, product: ProductOut) -> None:
    session.add(OutboxEvent(product_id=product.id, event_type=event_type, payload=product.model_dump(mode="json")))
