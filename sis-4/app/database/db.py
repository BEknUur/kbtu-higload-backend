from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager

from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import TimeoutError as PoolTimeout
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine

from app.config import settings
from app.resilience import CircuitBreaker, Unavailable


def _engine(url: str) -> AsyncEngine:
    # The pool is the bulkhead: 10 connections per pool, a request waits at most db_timeout for one,
    # and reads (replica) and writes (primary) have separate pools, so slow reads cannot starve writes.
    return create_async_engine(
        url,
        pool_size=10,
        max_overflow=0,
        pool_timeout=settings.db_timeout,
        connect_args={"command_timeout": settings.db_timeout, "timeout": settings.db_connect_timeout},
    )


def is_outage(exc: BaseException) -> bool:
    """The database is down or too slow: refused/lost connection, query timeout, pool wait timeout.

    Business errors (unique violation, no row) mean the database answered, so they are not outages.
    """
    if isinstance(exc, DBAPIError):
        return exc.connection_invalidated
    return isinstance(exc, (OSError, PoolTimeout))


def guarded(
    factory: async_sessionmaker[AsyncSession], breaker: CircuitBreaker
) -> Callable[[], AbstractAsyncContextManager[AsyncSession]]:
    @asynccontextmanager
    async def session() -> AsyncIterator[AsyncSession]:
        breaker.check()
        try:
            async with factory() as s:
                yield s
        except Exception as exc:
            if not is_outage(exc):
                breaker.success()
                raise
            breaker.failure()
            # One error type for every outage (refused, lost connection, query or pool timeout),
            # so the API maps all of them to 503 in one place.
            raise Unavailable(f"{breaker.name}: {type(exc).__name__}: {exc}") from exc
        breaker.success()

    return session


engine = _engine(settings.database_url)
read_engine = _engine(settings.read_database_url or settings.database_url)

primary_breaker = CircuitBreaker("postgres-primary", settings.breaker_threshold, settings.breaker_reset)
read_breaker = CircuitBreaker("postgres-read", settings.breaker_threshold, settings.breaker_reset)

Session = guarded(async_sessionmaker(engine, expire_on_commit=False), primary_breaker)
ReadSession = guarded(async_sessionmaker(read_engine, expire_on_commit=False), read_breaker)


async def dispose() -> None:
    await engine.dispose()
    await read_engine.dispose()
