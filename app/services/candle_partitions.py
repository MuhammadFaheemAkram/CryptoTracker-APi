"""
The minute candles' daily partitions (Phase 5), TrackLite's way.

    candles_1m                          the parent (no rows of its own)
      candles_1m_20261201 ... candles_1m_20261218
      ^ today - 14 days (retention)       ^ today + 3 days

An INSERT whose bucket_start has no partition FAILS ("no partition of
relation candles_1m found for row"). For the ingester that's worse than a
lost row: every database error on the leader's connection means "I can't
prove I still lead", and it steps down. So the partitions must exist BEFORE
the minutes arrive:

  - the worker, at startup and every day at 00:05 UTC: today - retention ..
    today + 3 days, and the days older than the retention are DROPPED
  - the ingester's leader, when it starts leading and before writing a
    minute of a day it hasn't checked yet (app/ingester/candle_store.py), so
    the market never depends on the worker running
  - the tests (tests/conftest.py)

Why no DEFAULT partition? Rows in it would have to be moved later, and while
it holds rows for a day, PostgreSQL refuses to create that day's partition.

CREATE + ATTACH, NOT "PARTITION OF" (TrackLite's lesson): `CREATE TABLE ...
PARTITION OF` locks the parent ACCESS EXCLUSIVE, so the leader's minute
writes would wait; `CREATE TABLE (LIKE ...)` + `ATTACH PARTITION` takes only
SHARE UPDATE EXCLUSIVE on the parent, which doesn't block INSERT or SELECT.

DROPPING a day: DETACH, then DROP the detached table. DETACH (without
CONCURRENTLY, which can't run in a transaction) briefly locks the parent:
once a day, a few milliseconds, while nobody writes old minutes.

TWO PROCESSES AT ONCE (the worker and the ingester, after midnight) would
both see "tomorrow is missing" and the second CREATE would fail. A
transaction-level ADVISORY LOCK makes them take turns.
"""

import logging
import re
from collections.abc import Iterable
from datetime import UTC, date, datetime, time, timedelta

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.models.candle import MINUTE_PARTITION_PREFIX

logger = logging.getLogger(__name__)

# Any number, the same in every process: "the lock for candle partitions".
PARTITION_LOCK_ID = 7501

PARTITION_TABLE = re.compile(r"candles_1m_(\d{8})")


def is_minute_partition(table_name: str | None) -> bool:
    """True for a daily partition's table (alembic/env.py ignores them)."""
    return bool(table_name) and PARTITION_TABLE.fullmatch(table_name) is not None


def partition_name(day: date) -> str:
    """2026-12-15 -> "candles_1m_20261215"."""
    return f"{MINUTE_PARTITION_PREFIX}{day:%Y%m%d}"


def day_of_partition(table_name: str) -> date | None:
    match = PARTITION_TABLE.fullmatch(table_name)
    if match is None:
        return None
    return datetime.strptime(match.group(1), "%Y%m%d").date()


def utc_midnight(day: date) -> datetime:
    return datetime.combine(day, time(0, 0), tzinfo=UTC)


def days_to_keep(today: date) -> list[date]:
    """From the retention's first day to N days ahead."""
    first = today - timedelta(days=settings.candle_minute_retention_days)
    last = today + timedelta(days=settings.candle_partition_days_ahead)
    days = []
    for offset in range((last - first).days + 1):
        days.append(first + timedelta(days=offset))
    return days


async def existing_partitions(session: AsyncSession) -> set[str]:
    """The tables attached to candles_1m (pg_inherits lists a parent's children)."""
    rows = await session.execute(
        text(
            """
            SELECT child.relname
            FROM pg_inherits
            JOIN pg_class AS child ON child.oid = pg_inherits.inhrelid
            WHERE pg_inherits.inhparent = 'candles_1m'::regclass
            """
        )
    )
    return set(rows.scalars())


async def create_missing_partitions(session: AsyncSession, days: Iterable[date]) -> list[str]:
    """Create the partitions of `days` that don't exist yet. Runs in the caller's transaction."""
    await session.execute(text("SELECT pg_advisory_xact_lock(:lock_id)"), {"lock_id": PARTITION_LOCK_ID})
    existing = await existing_partitions(session)  # read AFTER the lock: the other process may have made some
    created = []
    for day in sorted(set(days)):
        name = partition_name(day)
        if name in existing:
            continue
        # DDL takes no bind parameters. The name and the bounds come from a
        # `date` formatted here, never from a request.
        start = utc_midnight(day).isoformat()
        end = utc_midnight(day + timedelta(days=1)).isoformat()
        await session.execute(text(f"CREATE TABLE {name} (LIKE candles_1m INCLUDING DEFAULTS INCLUDING CONSTRAINTS)"))
        await session.execute(text(f"ALTER TABLE candles_1m ATTACH PARTITION {name} FOR VALUES FROM ('{start}') TO ('{end}')"))
        created.append(name)
    if created:
        logger.info("Created %d minute-candle partition(s): %s .. %s", len(created), created[0], created[-1])
    return created


async def drop_old_partitions(session: AsyncSession, today: date) -> list[str]:
    """Detach and drop the days before the retention window. Caller commits."""
    await session.execute(text("SELECT pg_advisory_xact_lock(:lock_id)"), {"lock_id": PARTITION_LOCK_ID})
    first_kept = today - timedelta(days=settings.candle_minute_retention_days)
    dropped = []
    for name in sorted(await existing_partitions(session)):
        day = day_of_partition(name)
        if day is None or day >= first_kept:
            continue
        await session.execute(text(f"ALTER TABLE candles_1m DETACH PARTITION {name}"))
        await session.execute(text(f"DROP TABLE {name}"))
        dropped.append(name)
    if dropped:
        logger.info("Dropped %d minute-candle partition(s) older than %s days: %s .. %s",
                    len(dropped), settings.candle_minute_retention_days, dropped[0], dropped[-1])
    return dropped


async def maintain_partitions(session: AsyncSession, today: date) -> tuple[list[str], list[str]]:
    """The worker's daily job: create what's missing, drop what's too old. Caller commits."""
    created = await create_missing_partitions(session, days_to_keep(today))
    dropped = await drop_old_partitions(session, today)
    return created, dropped
