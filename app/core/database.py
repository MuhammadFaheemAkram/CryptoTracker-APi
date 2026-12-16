"""
Database connection setup (ASYNC), carried over from FlagKit (Evently first wrote it).
Compare with SpendWise's app/core/database.py.

    SpendWise (sync)                      CryptoTracker (async)
    -------------------------------       -----------------------------------
    create_engine(...)                    create_async_engine(...)
    sessionmaker(...)  -> Session         async_sessionmaker(...) -> AsyncSession
    with SessionLocal() as session:       async with SessionLocal() as session:
    db.execute(...) / db.commit()         await db.execute(...) / await db.commit()

WHAT "AWAIT db.execute()" REALLY DOES
-------------------------------------
asyncpg sends the SQL to PostgreSQL and then the coroutine SUSPENDS. While
PostgreSQL works, the event loop's one thread runs other requests. When the
answer arrives on the socket, the loop resumes this coroutine right after
the `await`.

Android analogy: engine + SessionLocal ~ the Room database builder,
AsyncSession ~ a DAO whose methods are all `suspend fun`.
"""

from collections.abc import AsyncIterator

from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine

from app.core.config import settings


# POOL SIZE IN AN ASYNC APP
# -------------------------
# The pool is THE limit on concurrent database work:
#   - 1,000 requests at once, 20 connections -> 20 query, 980 wait in line
#     (cheaply: a waiting coroutine is a small object, not a thread)
#   - a request that waits longer than pool_timeout gets a 503 "busy" (see
#     app/core/exceptions.py) instead of hanging forever
# PostgreSQL's max_connections is 100 by default, shared by every process of
# every app on that server, so the pool stays small.
#
# TIME ZONE = UTC. Every TIMESTAMPTZ the server reads comes back in UTC, and
# the API sends it as ISO-8601 with "Z". The PHONE converts it to its own time
# zone for display. The server never formats a time for a person.
def create_db_engine(database_url: str, pool_size: int | None = None, max_overflow: int | None = None) -> AsyncEngine:
    """Engine factory shared by the app and the tests, so both behave the same."""
    return create_async_engine(
        database_url,
        echo=settings.sql_echo,
        pool_pre_ping=True,
        pool_size=pool_size if pool_size is not None else settings.db_pool_size,
        max_overflow=max_overflow if max_overflow is not None else settings.db_max_overflow,
        pool_timeout=settings.db_pool_timeout_seconds,
        connect_args={"server_settings": {"timezone": "UTC"}},
    )


engine = create_db_engine(settings.database_url)

# expire_on_commit=False is REQUIRED in async code, not just convenient.
# With True (the default), commit() marks every loaded object "stale", and
# the next `user.name` would quietly run a SELECT to reload it. Async code
# can't run that hidden query (there is no `await` in `user.name`), so
# SQLAlchemy would raise MissingGreenlet instead.
#
# autoflush=False -> SQL is sent only when WE call flush()/commit().
SessionLocal = async_sessionmaker(
    bind=engine,
    autoflush=False,
    expire_on_commit=False,
)


async def get_db() -> AsyncIterator[AsyncSession]:
    """
    One database session for ONE request.

    `async with` opens the session and GUARANTEES it is closed afterwards
    (connection returned to the pool), even if the endpoint raised an error.

    RULE: never share one AsyncSession between tasks running at the same time
    (e.g. two queries inside asyncio.gather). A session uses ONE connection,
    and a connection runs ONE query at a time.
    """
    async with SessionLocal() as session:
        yield session


def get_session_factory() -> async_sessionmaker:
    """
    Phase 7B: for code that opens its own short sessions instead of holding
    one for a request: a WebSocket lives an hour and needs the database once,
    for its `auth` message. A dependency, so the tests can swap in theirs.
    """
    return SessionLocal
