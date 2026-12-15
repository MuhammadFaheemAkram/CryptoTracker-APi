"""
Alembic environment, ASYNC template (`alembic init -t async alembic`).

Compare with SpendWise's alembic/env.py: the migration files themselves are
written exactly the same way (op.create_table, op.add_column ...). Only
the way Alembic CONNECTS changes:

    SpendWise:  create_engine(...)        with engine.connect() as connection:
                                              run the migrations
    CryptoTracker: create_async_engine(...)  async with engine.connect() as connection:
                                              await connection.run_sync(run the migrations)

WHY run_sync?
Alembic's migration code is plain synchronous Python (op.create_table()
doesn't `await`). `run_sync` hands the async connection to that sync code,
using SQLAlchemy's greenlet bridge. That bridge is the same machinery behind
AsyncSession, and the reason "greenlet" is installed. It's a tool for code
that you can't make async yourself.

Customized parts are marked "CUSTOMIZED".
"""

import asyncio
from logging.config import fileConfig

from sqlalchemy import pool
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import create_async_engine

from alembic import context

# CUSTOMIZED: our settings and ALL models (importing app.models registers every table).
from app.core.config import settings
from app.models import Base
from app.services.candle_partitions import is_minute_partition

config = context.config

if config.config_file_name is not None:
    fileConfig(config.config_file_name)

# CUSTOMIZED: the "desired" schema that --autogenerate compares with the real database.
target_metadata = Base.metadata

# CUSTOMIZED: single source of truth for the connection string (.env), not alembic.ini.
DATABASE_URL = settings.database_url


def include_object(object_, name, type_, reflected, compare_to) -> bool:
    """
    CUSTOMIZED (Phase 5): the minute candles' daily partitions
    (candles_1m_20261215 ...) are created and dropped by the worker
    (app/services/candle_partitions.py), not by migrations. Autogenerate
    would otherwise see them as "tables the models don't have" and offer to
    drop them.
    """
    if type_ == "table" and reflected and compare_to is None and is_minute_partition(name):
        return False
    return True


def run_migrations_offline() -> None:
    """`alembic upgrade head --sql`: print the SQL instead of running it (no connection)."""
    context.configure(
        url=DATABASE_URL,
        target_metadata=target_metadata,
        include_object=include_object,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )
    with context.begin_transaction():
        context.run_migrations()


def do_run_migrations(connection: Connection) -> None:
    """Plain SYNC code: called through connection.run_sync() below."""
    context.configure(
        connection=connection,
        target_metadata=target_metadata,
        include_object=include_object,
        compare_type=True,  # CUSTOMIZED: also detect column TYPE changes
    )
    with context.begin_transaction():
        context.run_migrations()


async def run_async_migrations() -> None:
    # NullPool: a one-off command needs no connection pool.
    engine = create_async_engine(DATABASE_URL, poolclass=pool.NullPool)

    async with engine.connect() as connection:
        await connection.run_sync(do_run_migrations)

    await engine.dispose()


def run_migrations_online() -> None:
    """The normal case. asyncio.run() starts an event loop just for this command."""
    asyncio.run(run_async_migrations())


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
