"""
YOUR PORTFOLIO'S VALUE OVER TIME (Phase 6B):
GET /v1/me/portfolio/history?range=1D|7D|1M|1Y|ALL&currency=

    value at moment T = Σ over coins  (coins held at T) × (the coin's close at T) × (the currency's rate at T)

THE QUERY (one statement, HISTORY_SQL below)
    1. grid      the moments to draw: the end of every closed bucket of the
                 range (the same buckets as the coin charts, app/market/candles.py)
    2. events    the person's transactions as +amount / -amount, UNION ALL one
                 "marker" row per (moment, coin) with 0
    3. held      ONE running sum per coin over that merged timeline (a window
                 function): at a marker row it is exactly "coins held at T".
                 One sort of (transactions + moments × coins) rows, instead of
                 re-adding the ledger for every moment.
    4. price     per marker: the last candle that CLOSED by T, one backward
                 probe of the candle table's (coin_id, bucket_start) index,
                 bounded by a lookback (so the partitioned minute table is
                 pruned to one or two days' partitions)
    5. sum       per moment, in SQL; Python multiplies by that day's rate.

A coin with no candle within the lookback (a delisted coin, or before our
candle history starts) adds nothing at that moment, and its id is listed in
`missingPrices`: the chart must not pretend to know.

Points start at the first moment after your first transaction (no flat line
of zeros before you owned anything).

CACHED like the charts (Redis, until the range's next bucket closes), and
checked against two versions, so it's never stale:
  - the ledger's version (the `portfolios` row, bumped by every write);
  - the candle generations of the coins you hold (bumped by the worker when
    the past changes: provisional minutes replaced, gaps filled).
Redis down: built every time. Slower, still correct.
"""

import asyncio
import json
import logging
import math
from datetime import date, datetime, timedelta
from decimal import Decimal, localcontext

from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core import clock
from app.core.exceptions import FxRateUnavailableError
from app.domain.ledger import money
from app.domain.money import MONEY_CONTEXT, decimal_to_text
from app.market.candles import DAY, HOUR, MINUTE, RANGES, chart_window, resolution_label
from app.models import User
from app.models.portfolio import Portfolio, PortfolioTransaction
from app.schemas.common import utc_z_text
from app.services.candle_sync import generation_key
from app.services.chart_service import TABLE_NAMES
from app.services.fx import RateTimeline, rate_timeline

logger = logging.getLogger(__name__)

HISTORY_RANGES = ("1D", "7D", "1M", "1Y", "ALL")  # LIVE is the market's, not a portfolio's
CANDLE_WIDTH = {"1m": MINUTE, "1h": HOUR, "1d": DAY}
# How far back a price may come from. Bounded, so a missing coin isn't
# priced from a year-old candle, and the minute table's partitions are pruned.
PRICE_LOOKBACK = {"1m": timedelta(hours=1), "1h": timedelta(days=2), "1d": timedelta(days=7)}

HISTORY_SQL = """
WITH grid AS (
    SELECT g AS at
    FROM generate_series(CAST(:first AS timestamptz), CAST(:last AS timestamptz), CAST(:width AS interval)) AS g
),
mine AS (
    SELECT coin_id, type, amount, executed_at
    FROM portfolio_transactions
    WHERE user_id = :user_id AND deleted_at IS NULL AND executed_at <= :last
),
events AS (
    SELECT coin_id, executed_at AS at, 0 AS kind, CASE WHEN type = 'SELL' THEN -amount ELSE amount END AS delta
    FROM mine
    UNION ALL
    SELECT coins.coin_id, grid.at, 1 AS kind, 0 AS delta
    FROM grid CROSS JOIN (SELECT DISTINCT coin_id FROM mine) AS coins
),
held AS (
    SELECT coin_id, at, kind,
           sum(delta) OVER (PARTITION BY coin_id ORDER BY at, kind ROWS UNBOUNDED PRECEDING) AS amount
    FROM events
)
SELECT held.at,
       sum(held.amount * price.close) AS value,
       array_agg(held.coin_id) FILTER (WHERE price.close IS NULL) AS missing
FROM held
LEFT JOIN LATERAL (
    SELECT c.close
    FROM {table} AS c
    WHERE c.coin_id = held.coin_id
      AND c.bucket_start <= held.at - CAST(:candle_width AS interval)
      AND c.bucket_start > held.at - CAST(:lookback AS interval)
    ORDER BY c.bucket_start DESC
    LIMIT 1
) AS price ON true
WHERE held.kind = 1 AND held.amount > 0
GROUP BY held.at
"""


def cache_key(user_id, range_name: str, currency: str) -> str:
    return f"ct:portfolio:history:{user_id}:{range_name}:{currency}"


class PortfolioHistoryService:
    def __init__(self, db: AsyncSession, redis: Redis, user: User):
        self.db = db
        self.redis = redis
        self.user = user

    async def history(self, range_name: str, currency: str) -> tuple[bytes, datetime]:
        """The JSON body, and when it changes next."""
        key = cache_key(self.user.id, range_name, currency)
        chart = RANGES[range_name]
        # The versions BEFORE the data: a write that lands while we build
        # leaves an entry with an older version, rebuilt at the next request.
        version = await self.db.scalar(select(Portfolio.version).where(Portfolio.user_id == self.user.id)) or 0
        coins = list((await self.db.execute(
            select(PortfolioTransaction.coin_id).where(
                PortfolioTransaction.user_id == self.user.id, PortfolioTransaction.deleted_at.is_(None)
            ).distinct().order_by(PortfolioTransaction.coin_id)
        )).scalars())
        stamp = await self._stamp(version, chart.table, coins)
        cached = await self._read_cache(key, stamp)
        if cached is not None:
            return cached
        async with build_lock(key):
            cached = await self._read_cache(key, stamp)
            if cached is not None:
                return cached
            body, next_update_at = await self._build(range_name, currency)
            if stamp is not None:
                await self._write_cache(key, body, stamp, next_update_at)
            return body, next_update_at

    async def _build(self, range_name: str, currency: str) -> tuple[bytes, datetime]:
        chart = RANGES[range_name]
        now = clock.utc_now()
        first_trade = await self.db.scalar(
            select(func.min(PortfolioTransaction.executed_at)).where(
                PortfolioTransaction.user_id == self.user.id, PortfolioTransaction.deleted_at.is_(None)
            )
        )
        window = chart_window(chart, now, first_trade)
        points = []
        missing: set[str] = set()
        moments = grid_moments(window.start, window.end, window.width, first_trade)
        if moments:
            rows = await self.db.execute(
                text(HISTORY_SQL.format(table=TABLE_NAMES[chart.table])),
                {
                    "first": moments[0], "last": moments[-1], "width": window.width, "user_id": self.user.id,
                    "candle_width": CANDLE_WIDTH[chart.table], "lookback": PRICE_LOOKBACK[chart.table],
                },
            )
            values = {}
            for row in rows.all():
                values[row.at] = row.value
                if row.missing:
                    missing.update(row.missing)
            rates = await self._rates(currency, moments[0], moments[-1])
            with localcontext(MONEY_CONTEXT):
                for moment in moments:
                    rate = rates.rate_on(rate_day(moment))
                    if rate is None:
                        continue  # no rate known for that day: no point rather than a wrong one
                    value = values.get(moment) or Decimal(0)
                    points.append({"time": utc_z_text(moment), "value": decimal_to_text(money(value * rate))})
        body = {
            "currency": currency,
            "range": chart.name,
            "resolution": resolution_label(window.width),
            "from": utc_z_text(window.start),
            "to": utc_z_text(window.end),
            "nextUpdateAt": utc_z_text(window.next_update_at),
            "points": points,
            "missingPrices": sorted(missing),
        }
        return json.dumps(body, separators=(",", ":")).encode("utf-8"), window.next_update_at

    async def _rates(self, currency: str, first: datetime, last: datetime) -> RateTimeline:
        rates = await rate_timeline(self.db, currency, rate_day(first), rate_day(last))
        if rates.is_empty:
            raise FxRateUnavailableError(f"No {currency} exchange rate has been loaded yet. Try USD, or later.")
        return rates

    # ------------------------------------------------------------------ cache

    async def _stamp(self, version: int, table: str, coins: list[str]) -> str | None:
        """What the cached body must have been built from; None when Redis is unreachable (no cache)."""
        generations = []
        if coins:
            try:
                keys = [generation_key(table, coin) for coin in coins]
                for value in await self.redis.mget(keys):
                    generations.append((value or b"0").decode())
            except (RedisError, OSError):
                return None
        return f"{version}|{','.join(generations)}"

    async def _read_cache(self, key: str, stamp: str | None) -> tuple[bytes, datetime] | None:
        if stamp is None:
            return None
        try:
            entry = await self.redis.hgetall(key)
        except (RedisError, OSError):
            return None
        if not entry or entry.get(b"stamp", b"").decode() != stamp:
            return None
        next_update_at = datetime.fromisoformat(entry[b"next"].decode())
        if clock.utc_now() >= next_update_at:
            return None
        return entry[b"body"], next_update_at

    async def _write_cache(self, key: str, body: bytes, stamp: str, next_update_at: datetime) -> None:
        try:
            async with self.redis.pipeline(transaction=True) as pipe:
                pipe.delete(key)
                pipe.hset(key, mapping={"body": body, "stamp": stamp, "next": next_update_at.isoformat()})
                seconds = max(1, math.ceil((next_update_at - clock.utc_now()).total_seconds()))
                pipe.expire(key, seconds)  # our seconds, not EXPIREAT (Phase 5's clock lesson)
                await pipe.execute()
        except (RedisError, OSError) as error:
            logger.warning("Portfolio history not cached (%s).", type(error).__name__)


def grid_moments(start: datetime, end: datetime, width: timedelta, first_trade: datetime | None) -> list[datetime]:
    """
    The end of every bucket in [start, end), from the first one that ends
    AFTER the first transaction. Nothing traded yet: no moments.
    """
    if first_trade is None:
        return []
    moments = []
    moment = start + width
    while moment <= end:
        if moment > first_trade:
            moments.append(moment)
        moment = moment + width
    return moments


def rate_day(moment: datetime) -> date:
    """
    The day whose rate applies at `moment`. A daily point at 00:00 is the
    close of the day BEFORE it, so it takes that day's rate (a microsecond
    earlier is still yesterday).
    """
    return (moment - timedelta(microseconds=1)).date()


# One build per (person, range, currency) per process at a time (single flight,
# as the charts). An asyncio.Lock belongs to one event loop.
_build_locks: dict[str, asyncio.Lock] = {}
_locks_loop: asyncio.AbstractEventLoop | None = None


def build_lock(key: str) -> asyncio.Lock:
    global _locks_loop
    loop = asyncio.get_running_loop()
    if _locks_loop is not loop:
        _build_locks.clear()
        _locks_loop = loop
    lock = _build_locks.get(key)
    if lock is None:
        if len(_build_locks) > 10_000:
            _build_locks.clear()  # per person: don't let the dict grow forever
        lock = asyncio.Lock()
        _build_locks[key] = lock
    return lock
