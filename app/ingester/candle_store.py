"""
The leader's candle writes (Phase 5), on the leader's own connection (so a
deposed leader can't write: app/ingester/leader.py).

    save_candles(lock, candles)      the open minutes -> candles_1m, every 5 s
    load_reference_24h(lock, now)    each coin's price 24 hours ago, every minute
    PartitionGuard                   no minute is written into a day without a partition

THE UPSERT IS THE MERGE RULE (app/market/candles.py), IN SQL

    open    = the earlier open_at's open       high = GREATEST(...)
    close   = the later close_at's close       low  = LEAST(...)
    volume  = added up, NULL + x = x
    ... WHERE NOT candles_1m.final

`final`: the worker has replaced the minute with Coinbase's own candle. A
late write from the leader (a tick dated a few minutes back) must not undo
the exchange's numbers.
"""

import logging
from collections.abc import Callable
from datetime import date, datetime, timedelta
from decimal import Decimal

from sqlalchemy import case, func, select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.ingester.leader import LeaderLock
from app.market.candles import MINUTE, PartialCandle
from app.models.candle import MinuteCandle
from app.services.candle_partitions import create_missing_partitions

logger = logging.getLogger(__name__)

# The reference for "24 h ago" may be up to this much older (a quiet coin
# with no trade at exactly 24 h ago). Older than that: no reference, and the
# source's own 24 h figure is used.
REFERENCE_TOLERANCE = timedelta(minutes=15)


async def save_candles(lock: LeaderLock, candles: list[PartialCandle]) -> None:
    """One multi-row upsert for every open minute (nothing at all when there are none)."""
    if len(candles) == 0:
        return
    rows = []
    for candle in candles:
        rows.append(
            {
                "coin_id": candle.coin_id,
                "bucket_start": candle.bucket_start,
                "open": candle.open,
                "high": candle.high,
                "low": candle.low,
                "close": candle.close,
                "volume": candle.volume,
                "open_at": candle.open_at,
                "close_at": candle.close_at,
            }
        )
    statement = insert(MinuteCandle).values(rows)
    new = statement.excluded
    table = MinuteCandle.__table__.c
    statement = statement.on_conflict_do_update(
        index_elements=[MinuteCandle.coin_id, MinuteCandle.bucket_start],
        set_={
            "open": case((new.open_at < table.open_at, new.open), else_=table.open),
            "open_at": func.least(table.open_at, new.open_at),
            "close": case((new.close_at >= table.close_at, new.close), else_=table.close),
            "close_at": func.greatest(table.close_at, new.close_at),
            "high": func.greatest(table.high, new.high),
            "low": func.least(table.low, new.low),
            "volume": case(
                (table.volume.is_(None), new.volume),
                (new.volume.is_(None), table.volume),
                else_=table.volume + new.volume,
            ),
        },
        where=table.final.is_(False),
    )
    await lock.execute(statement)


REFERENCE_SQL = text(
    """
    SELECT DISTINCT ON (coin_id) coin_id, close
    FROM candles_1m
    WHERE bucket_start >= :oldest AND bucket_start < :newest
    ORDER BY coin_id, bucket_start DESC
    """
)


async def load_reference_24h(lock: LeaderLock, now: datetime) -> dict[str, Decimal]:
    """
    Each coin's price 24 hours ago: the close of its last minute that ENDED
    by then (bucket_start + 1 min <= now - 24 h), at most 15 minutes older.
    A few hundred rows of one or two partitions (bucket_start is in the key).
    """
    target = now - timedelta(hours=24)
    newest = target - MINUTE + timedelta(microseconds=1)  # bucket_start + 1 min <= target
    oldest = target - REFERENCE_TOLERANCE
    prices = {}
    for row in await lock.fetch_all(REFERENCE_SQL, {"oldest": oldest, "newest": newest}):
        prices[row.coin_id] = row.close
    return prices


async def first_minute(lock: LeaderLock) -> datetime | None:
    """For tests and logs: the oldest minute we have."""
    return await lock.scalar(select(func.min(MinuteCandle.bucket_start)))


class PartitionGuard:
    """
    Makes sure every day the leader writes into has its partition, BEFORE
    the INSERT: a missing partition is a database error, and any database
    error on the leader's connection ends its leadership.

    The partitions are created on a SEPARATE session (DDL plus an advisory
    lock: app/services/candle_partitions.py), never on the leader's
    connection. Days already checked are remembered, so after the first
    check a write costs nothing extra (a new day comes once a day).
    """

    def __init__(self, session_factory: Callable[[], AsyncSession]):
        self.session_factory = session_factory
        self.ready: set[date] = set()

    async def ensure(self, days: set[date]) -> None:
        missing = days - self.ready
        if len(missing) == 0:
            return
        # Tomorrow too: the first minute after midnight shouldn't wait for DDL.
        wanted = set(missing)
        for day in missing:
            wanted.add(day + timedelta(days=1))
        async with self.session_factory() as session:
            await create_missing_partitions(session, wanted)
            await session.commit()
        self.ready = self.ready | wanted
