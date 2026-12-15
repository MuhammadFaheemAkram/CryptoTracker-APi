"""
THE WORKER'S CANDLE JOBS (Phase 5): history from the exchanges, roll-ups,
sparklines.

                          the ingester's minutes (provisional, every 5 s)
                                       │
    Coinbase REST ──sync_minutes──>  candles_1m ──rollup──> candles_1h ──rollup──> candles_1d
    (the exchange's own              (final = true)          ^                       ^
     minutes, every 5 min)                                   │ first run: a month    │ first run: since
                                                             │ of hours              │ the coin was listed
    CoinGecko market chart ──(coins Coinbase doesn't trade)──┴───────────────────────┘
                                       │
                         sparklines <──┘ the last 7 days of hours -> coins.sparkline_7d

PROVISIONAL, THEN FINAL ("trust, but verify")
The ingester's minutes come from Coinbase's TICKER channel, which batches
trades when the market is busy: the price path is right, but some trades
(and their volume) are missing. Every 5 minutes the worker asks Coinbase
for its own candles of the minutes that closed since the last run and
replaces ours with them (final = true). The same call fills GAPS: minutes
the ingester never wrote (it was down, or between leaders) are simply there
in the exchange's answer. Nothing has to detect a gap first.

The bookmark (candle_sync.synced_until) says how far the exchange's minutes
have been applied. After a long outage of the worker, the next runs catch
up 300 minutes per call, within a time budget per run, and continue where
they stopped: a catch-up never blocks the other jobs for long.

FIRST RUN: HISTORY
A brand-new server has no history, so the 1Y chart would be empty for a
year. The first run fetches, per coin:
    Coinbase    minutes for the last 24 h, hours for 31 days, days since the
                coin was listed (BTC: 2015, 14 calls of 300 days)
    CoinGecko   hours for 31 days, days for 365 (its limit without a plan)
paced by a budget shared through Redis (Coinbase: 5 calls/s; CoinGecko:
the Phase 3 bucket). Only with the real market (MARKET_FEED=live, or
CANDLE_BACKFILL=true): real history in front of simulated prices would draw
a cliff.

ROLL-UPS: RECOMPUTE, DON'T ADD
Every minute, the last 3 closed hours are recomputed from their minutes,
and the last 2 closed days from their hours. Recomputing is idempotent: a
late minute, a corrected minute, a second worker running the same job, all
give the same hour. A running total would count a corrected minute twice.

WHO NEEDS TO KNOW: CACHE GENERATIONS
Charts are cached until their next bucket closes (app/services/chart_service.py).
When a job changes buckets that are already closed (a minute replaced by the
exchange's, a gap filled, history added), it increments the coin's
generation for that table in Redis (ct:candles:gen:<table>:<coin>), and the
cached charts of that coin stop matching. Only coins whose rows really
changed are bumped: the upserts say `WHERE ... IS DISTINCT FROM ...`.
"""

import asyncio
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import select, text, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.integrations.coinbase import CANDLES_PER_CALL, CoinbaseCandles, CoinbaseError
from app.integrations.coingecko import CoinGeckoClient, CoinGeckoError
from app.market.candles import DAY, HOUR, MINUTE, ExchangeCandle, candles_from_points, floor_to
from app.models.candle import CandleSync, DayCandle, HourCandle, MinuteCandle
from app.models.coin import Coin, CoinSource
from app.services.candle_partitions import create_missing_partitions

logger = logging.getLogger(__name__)

STEP = {"1m": MINUTE, "1h": HOUR, "1d": DAY}
TABLES = {"1m": MinuteCandle, "1h": HourCandle, "1d": DayCandle}
VENUE_COINBASE = "coinbase"
VENUE_COINGECKO = "coingecko"
# CoinGecko's free history: 365 days.
COINGECKO_MAX_DAYS = 365
ROLLUP_HOURS = 3
ROLLUP_DAYS = 2


def generation_key(table: str, coin_id: str) -> str:
    return f"ct:candles:gen:{table}:{coin_id}"


@dataclass
class SyncReport:
    """What one sync run did (logged, returned by the job, and asserted by the tests)."""

    calls: int = 0
    minutes_filled: int = 0  # a minute we didn't have at all (a gap)
    minutes_quiet: int = 0  # one we didn't have because nothing traded: the exchange's flat, zero-volume minute
    minutes_corrected: int = 0  # ours differed from the exchange's (OHLC or volume)
    minutes_confirmed: int = 0  # ours matched: only marked final
    history_rows: int = 0  # hours and days from the first-run history / CoinGecko fills
    errors: list[str] = field(default_factory=list)
    out_of_time: bool = False
    skipped: bool = False  # another sync held the lock: this run did nothing
    changed: dict[str, set[str]] = field(default_factory=lambda: {"1m": set(), "1h": set(), "1d": set()})
    # The minute range each coin's final minutes covered (to roll up those hours).
    touched_minutes: dict[str, tuple[datetime, datetime]] = field(default_factory=dict)

    def __str__(self) -> str:
        if self.skipped:
            return "skipped: another sync is running"
        text_ = (f"{self.calls} calls; minutes: {self.minutes_filled} filled, {self.minutes_quiet} quiet, "
                 f"{self.minutes_corrected} corrected, {self.minutes_confirmed} confirmed; "
                 f"{self.history_rows} history rows")
        if self.out_of_time:
            text_ = text_ + "; out of time (continues next run)"
        if self.errors:
            text_ = text_ + f"; errors: {'; '.join(self.errors[:3])}"
        return text_


# The advisory lock key for "a candle sync is running" (7501 = partitions).
SYNC_LOCK_KEY = 7502


async def primary_sources(db: AsyncSession) -> dict[str, tuple[str, str]]:
    """Each LISTED coin's primary source: coin id -> (venue, product id)."""
    rows = await db.execute(
        select(CoinSource.coin_id, CoinSource.venue, CoinSource.product_id)
        .join(Coin, Coin.id == CoinSource.coin_id)
        .where(CoinSource.enabled.is_(True), Coin.is_listed.is_(True))
        .order_by(CoinSource.coin_id, CoinSource.priority, CoinSource.venue)
    )
    primaries: dict[str, tuple[str, str]] = {}
    for coin_id, venue, product_id in rows:
        if coin_id not in primaries:
            primaries[coin_id] = (venue, product_id)
    return primaries


async def bookmark(db: AsyncSession, coin_id: str, resolution: str, venue: str) -> CandleSync:
    """
    The coin's bookmark for this resolution; a new one when the venue changed (a new source).

    Created with INSERT ... ON CONFLICT DO NOTHING, then read: two writers
    creating the same bookmark both end up with the one row, instead of the
    second failing on the primary key (found live, before the sync lock
    existed: the startup sync and the first cron sync overlapped).
    """
    await db.execute(
        insert(CandleSync)
        .values(coin_id=coin_id, resolution=resolution, venue=venue)
        .on_conflict_do_nothing(index_elements=[CandleSync.coin_id, CandleSync.resolution])
    )
    row = await db.get(CandleSync, (coin_id, resolution))
    if row.venue != venue:
        row.venue = venue
        row.synced_until = None
        row.oldest_at = None
        row.history_done = False
    return row


# --------------------------------------------------------------------------- writing


def candle_row(coin_id: str, candle: ExchangeCandle) -> dict:
    return {
        "coin_id": coin_id,
        "bucket_start": candle.bucket_start,
        "open": candle.open,
        "high": candle.high,
        "low": candle.low,
        "close": candle.close,
        "volume": candle.volume,
    }


async def write_final_minutes(db: AsyncSession, coin_id: str, candles: list[ExchangeCandle], report: SyncReport) -> None:
    """
    The exchange's minutes replace ours (final = true). Each is classified
    first, against what we had: filled (missing), corrected (different),
    confirmed (the same numbers). That's the measurement of how good the
    ingester's provisional minutes are (docs/PHASE_5_SUMMARY.md).

    QUIET, NOT FILLED: found live, Coinbase also returns a flat candle with
    volume 0 for a minute in which nothing traded (open = high = low = close
    = the last price). We have no minute there because there was no trade,
    not because we missed one. Counted as a gap, every quiet coin looked
    like a broken ingester (~16 "gaps" every 5 minutes, all of them quiet).
    They are still written: the chart stays continuous.
    """
    if len(candles) == 0:
        return
    existing = {}
    rows = await db.execute(
        select(MinuteCandle).where(
            MinuteCandle.coin_id == coin_id,
            MinuteCandle.bucket_start >= candles[0].bucket_start,
            MinuteCandle.bucket_start <= candles[-1].bucket_start,
        )
    )
    for minute in rows.scalars():
        existing[minute.bucket_start] = (minute.open, minute.high, minute.low, minute.close, minute.volume, minute.final)

    values = []
    changed = False
    for candle in candles:
        before = existing.get(candle.bucket_start)
        if before is None:
            if candle.volume == 0:
                report.minutes_quiet = report.minutes_quiet + 1
            else:
                report.minutes_filled = report.minutes_filled + 1
            changed = True
        elif before[:5] != (candle.open, candle.high, candle.low, candle.close, candle.volume):
            if not before[5]:
                report.minutes_corrected = report.minutes_corrected + 1
            changed = True
        elif not before[5]:
            report.minutes_confirmed = report.minutes_confirmed + 1
        row = candle_row(coin_id, candle)
        row["open_at"] = candle.bucket_start
        row["close_at"] = candle.bucket_start + MINUTE - timedelta(microseconds=1)
        row["final"] = True
        values.append(row)

    statement = insert(MinuteCandle).values(values)
    new = statement.excluded
    statement = statement.on_conflict_do_update(
        index_elements=[MinuteCandle.coin_id, MinuteCandle.bucket_start],
        set_={"open": new.open, "high": new.high, "low": new.low, "close": new.close, "volume": new.volume,
              "open_at": new.open_at, "close_at": new.close_at, "final": True},
    )
    await db.execute(statement)
    if changed:
        report.changed["1m"].add(coin_id)
    first, last = candles[0].bucket_start, candles[-1].bucket_start
    if coin_id in report.touched_minutes:
        first = min(first, report.touched_minutes[coin_id][0])
        last = max(last, report.touched_minutes[coin_id][1])
    report.touched_minutes[coin_id] = (first, last)


async def write_history(db: AsyncSession, table: str, coin_id: str, candles: list[ExchangeCandle],
                        replace: bool, report: SyncReport) -> None:
    """
    Hours or days from an exchange. replace=True (Coinbase): the exchange's
    numbers win. replace=False (CoinGecko's price points): only buckets we
    don't have, since our own roll-up from minutes is better than a few points.
    """
    if len(candles) == 0:
        return
    model = TABLES[table]
    values = []
    for candle in candles:
        values.append(candle_row(coin_id, candle))
    statement = insert(model).values(values)
    if replace:
        new = statement.excluded
        statement = statement.on_conflict_do_update(
            index_elements=[model.coin_id, model.bucket_start],
            set_={"open": new.open, "high": new.high, "low": new.low, "close": new.close, "volume": new.volume},
            where=text(
                f"({model.__tablename__}.open, {model.__tablename__}.high, {model.__tablename__}.low, "
                f"{model.__tablename__}.close, {model.__tablename__}.volume) IS DISTINCT FROM "
                "(excluded.open, excluded.high, excluded.low, excluded.close, excluded.volume)"
            ),
        )
    else:
        statement = statement.on_conflict_do_nothing(index_elements=[model.coin_id, model.bucket_start])
    result = await db.execute(statement.returning(model.coin_id))
    written = len(result.all())
    if written > 0:
        report.history_rows = report.history_rows + written
        report.changed[table].add(coin_id)


# --------------------------------------------------------------------------- Coinbase


async def sync_minutes(db: AsyncSession, client: CoinbaseCandles, coin_id: str, product_id: str,
                       now: datetime, deadline: float, report: SyncReport) -> None:
    """
    The exchange's minutes since the bookmark (or the last 24 h the first
    time), up to the last minute that closed at least a minute ago. 300 per
    call; the bookmark moves after each page, so a run that runs out of time
    loses nothing.
    """
    mark = await bookmark(db, coin_id, "1m", VENUE_COINBASE)
    end = floor_to(now, MINUTE) - MINUTE
    oldest_allowed = floor_to(now, DAY) - timedelta(days=settings.candle_minute_retention_days - 1)
    start = mark.synced_until
    if start is None:
        start = end - timedelta(hours=settings.candle_backfill_minutes_hours)
    start = max(start, oldest_allowed)
    days = set()
    day = floor_to(start, DAY)
    while day <= end:
        days.add(day.date())
        day = day + DAY
    if start < end:
        await create_missing_partitions(db, days)
    while start < end:
        if time.monotonic() > deadline:
            report.out_of_time = True
            break
        page_end = min(end, start + CANDLES_PER_CALL * MINUTE)
        candles = await client.candles(product_id, "1m", start, page_end)
        report.calls = report.calls + 1
        await write_final_minutes(db, coin_id, candles, report)
        mark.synced_until = page_end
        if mark.oldest_at is None:
            mark.oldest_at = start
        await db.commit()
        start = page_end


async def backfill_hours(db: AsyncSession, client: CoinbaseCandles, coin_id: str, product_id: str,
                         now: datetime, deadline: float, report: SyncReport) -> None:
    """The first run: a month of the exchange's hours, oldest first, resumable."""
    mark = await bookmark(db, coin_id, "1h", VENUE_COINBASE)
    if mark.history_done:
        return
    end = floor_to(now, HOUR)
    start = mark.synced_until or end - timedelta(days=settings.candle_backfill_hours_days)
    while start < end:
        if time.monotonic() > deadline:
            report.out_of_time = True
            return
        page_end = min(end, start + CANDLES_PER_CALL * HOUR)
        candles = await client.candles(product_id, "1h", start, page_end)
        report.calls = report.calls + 1
        await write_history(db, "1h", coin_id, candles, replace=True, report=report)
        mark.synced_until = page_end
        mark.oldest_at = mark.oldest_at or start
        await db.commit()
        start = page_end
    mark.history_done = True
    await db.commit()


async def backfill_days(db: AsyncSession, client: CoinbaseCandles, coin_id: str, product_id: str,
                        now: datetime, deadline: float, report: SyncReport) -> None:
    """
    The first run: every day the exchange has, walking BACKWARDS 300 days a
    call until a page comes back empty (before the coin was listed). The
    newest days first, so the 1Y chart is right after the first call.
    """
    mark = await bookmark(db, coin_id, "1d", VENUE_COINBASE)
    if mark.history_done:
        return
    page_end = mark.oldest_at or floor_to(now, DAY)
    while True:
        if time.monotonic() > deadline:
            report.out_of_time = True
            return
        page_start = page_end - CANDLES_PER_CALL * DAY
        candles = await client.candles(product_id, "1d", page_start, page_end)
        report.calls = report.calls + 1
        await write_history(db, "1d", coin_id, candles, replace=True, report=report)
        mark.oldest_at = page_start
        if mark.synced_until is None:
            mark.synced_until = page_end
        if len(candles) == 0:
            mark.history_done = True
            await db.commit()
            return
        await db.commit()
        page_end = page_start


# --------------------------------------------------------------------------- CoinGecko


async def fill_from_coingecko(db: AsyncSession, coingecko: CoinGeckoClient, coin_id: str,
                              now: datetime, report: SyncReport) -> None:
    """
    Coins Coinbase doesn't trade: hours and days from CoinGecko's price
    points. First run: 31 days of hours, 365 days of days. Then, once an
    hour, the last 2 days of hours, for the hours we have no minutes for
    (the ingester was down: our poller's minutes are missing).
    """
    hours = await bookmark(db, coin_id, "1h", VENUE_COINGECKO)
    this_hour = floor_to(now, HOUR)
    if hours.synced_until is None or hours.synced_until < this_hour:
        days_back = 2 if hours.history_done else settings.candle_backfill_hours_days
        points = await coingecko.market_chart(coin_id, days_back)
        report.calls = report.calls + 1
        closed = []
        for candle in candles_from_points(points, HOUR):
            if candle.bucket_start < this_hour:
                closed.append(candle)
        await write_history(db, "1h", coin_id, closed, replace=False, report=report)
        hours.synced_until = this_hour
        hours.history_done = True
        await db.commit()

    days = await bookmark(db, coin_id, "1d", VENUE_COINGECKO)
    if not days.history_done:
        today = floor_to(now, DAY)
        points = await coingecko.market_chart(coin_id, COINGECKO_MAX_DAYS)
        report.calls = report.calls + 1
        closed = []
        for candle in candles_from_points(points, DAY):
            if candle.bucket_start < today:
                closed.append(candle)
        await write_history(db, "1d", coin_id, closed, replace=False, report=report)
        days.synced_until = today
        days.oldest_at = closed[0].bucket_start if closed else today
        days.history_done = True
        await db.commit()


# --------------------------------------------------------------------------- one run


async def sync_candles(sessions: Callable[[], AsyncSession], coinbase: CoinbaseCandles,
                       coingecko: CoinGeckoClient | None, now: datetime, budget_seconds: float,
                       concurrency: int = 4) -> SyncReport:
    """
    Every listed coin, by its primary source, `concurrency` coins at a time
    (each on its own session: a session is one conversation, never shared
    between tasks). One coin's failure (an HTTP error, a delisted product)
    is logged and the others go on. Then the hours and days touched by new
    minutes are rolled up again.

    WHY SEVERAL AT ONCE: the live check found Coinbase's candles endpoint
    takes 2-4 s per call on its side. One call at a time, the first run's
    ~400 calls needed six runs (30 minutes) to finish. The calls are slow,
    not heavy: four in flight cost nothing, and the shared budget
    (coinbase_rest_calls_per_minute) still caps the rate, whatever runs.
    """
    report = SyncReport()
    # ONE SYNC AT A TIME: found live, the startup run and the first cron run
    # overlapped (both fetching the same pages, both creating the same
    # bookmarks). A session-level advisory lock, held on its own connection
    # for the whole run: if the worker dies, its connection closes and
    # PostgreSQL releases the lock by itself. A second run just skips.
    async with sessions() as lock_session:
        got_it = await lock_session.scalar(text("SELECT pg_try_advisory_lock(:key)"), {"key": SYNC_LOCK_KEY})
        if not got_it:
            await lock_session.rollback()
            report.skipped = True
            return report
        try:
            await sync_all(sessions, coinbase, coingecko, now, budget_seconds, concurrency, report)
        finally:
            await lock_session.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": SYNC_LOCK_KEY})
            await lock_session.commit()
    return report


async def sync_all(sessions: Callable[[], AsyncSession], coinbase: CoinbaseCandles,
                   coingecko: CoinGeckoClient | None, now: datetime, budget_seconds: float,
                   concurrency: int, report: SyncReport) -> None:
    """sync_candles' work, under its lock."""
    deadline = time.monotonic() + budget_seconds
    async with sessions() as db:
        primaries = await primary_sources(db)
    gate = asyncio.Semaphore(concurrency)

    async def one_coin(coin_id: str) -> None:
        async with gate:
            if time.monotonic() > deadline:
                report.out_of_time = True
                return
            venue, product_id = primaries[coin_id]
            async with sessions() as db:
                try:
                    if venue == VENUE_COINBASE:
                        await sync_minutes(db, coinbase, coin_id, product_id, now, deadline, report)
                        await backfill_hours(db, coinbase, coin_id, product_id, now, deadline, report)
                        await backfill_days(db, coinbase, coin_id, product_id, now, deadline, report)
                    elif venue == VENUE_COINGECKO and coingecko is not None:
                        await fill_from_coingecko(db, coingecko, coin_id, now, report)
                except (CoinbaseError, CoinGeckoError, SQLAlchemyError) as error:
                    # One coin's failure, even a database one, is that coin's:
                    # an exception escaping gather() would abandon the other
                    # coins' tasks half-way.
                    await db.rollback()
                    report.errors.append(f"{coin_id}: {type(error).__name__}: {str(error)[:200]}")

    tasks = []
    for coin_id in sorted(primaries):
        tasks.append(one_coin(coin_id))
    await asyncio.gather(*tasks)

    async with sessions() as db:
        for coin_id, (first, last) in report.touched_minutes.items():
            changed = await rollup(db, floor_to(first, HOUR), floor_to(last, HOUR) + HOUR, coin_ids=[coin_id])
            for table in changed:
                report.changed[table] = report.changed[table] | changed[table]
        await db.commit()


# --------------------------------------------------------------------------- roll-ups


ROLLUP_SQL = """
INSERT INTO {target} (coin_id, bucket_start, open, high, low, close, volume)
SELECT coin_id,
       date_bin(CAST(:width AS interval), bucket_start, TIMESTAMPTZ '2001-01-01 00:00:00+00') AS bucket,
       (array_agg(open ORDER BY bucket_start))[1],
       max(high),
       min(low),
       (array_agg(close ORDER BY bucket_start DESC))[1],
       sum(volume)
FROM {source}
WHERE bucket_start >= :start AND bucket_start < :end {coin_filter}
GROUP BY coin_id, bucket
ON CONFLICT (coin_id, bucket_start) DO UPDATE
SET open = excluded.open, high = excluded.high, low = excluded.low,
    close = excluded.close, volume = excluded.volume
WHERE ({target}.open, {target}.high, {target}.low, {target}.close, {target}.volume)
      IS DISTINCT FROM (excluded.open, excluded.high, excluded.low, excluded.close, excluded.volume)
RETURNING coin_id
"""


async def rollup_range(db: AsyncSession, source: str, target: str, width: timedelta,
                       start: datetime, end: datetime, coin_ids: list[str] | None) -> set[str]:
    """Recompute target's buckets in [start, end) from source. Returns the coins whose rows changed."""
    coin_filter = ""
    parameters = {"width": width, "start": start, "end": end}
    if coin_ids is not None:
        coin_filter = "AND coin_id = ANY(:coin_ids)"
        parameters["coin_ids"] = coin_ids
    sql = ROLLUP_SQL.format(target=target, source=source, coin_filter=coin_filter)
    result = await db.execute(text(sql), parameters)
    changed = set()
    for (coin_id,) in result.all():
        changed.add(coin_id)
    return changed


async def rollup(db: AsyncSession, hours_start: datetime, hours_end: datetime,
                 coin_ids: list[str] | None = None) -> dict[str, set[str]]:
    """Hours in [hours_start, hours_end) from minutes, then the days that hold them from hours."""
    changed_hours = await rollup_range(db, "candles_1m", "candles_1h", HOUR, hours_start, hours_end, coin_ids)
    days_start = floor_to(hours_start, DAY)
    days_end = floor_to(hours_end - timedelta(microseconds=1), DAY) + DAY
    changed_days = await rollup_range(db, "candles_1h", "candles_1d", DAY, days_start, days_end, coin_ids)
    return {"1h": changed_hours, "1d": changed_days}


async def rollup_recent(db: AsyncSession, now: datetime) -> dict[str, set[str]]:
    """The every-minute job: the last 3 closed hours, and the last 2 closed days."""
    this_hour = floor_to(now, HOUR)
    changed_hours = await rollup_range(db, "candles_1m", "candles_1h", HOUR,
                                       this_hour - ROLLUP_HOURS * HOUR, this_hour, None)
    today = floor_to(now, DAY)
    changed_days = await rollup_range(db, "candles_1h", "candles_1d", DAY, today - ROLLUP_DAYS * DAY, today, None)
    await db.commit()
    return {"1h": changed_hours, "1d": changed_days}


async def bump_generations(redis: Redis, changed: dict[str, set[str]]) -> int:
    """The cached charts of these coins (per table) are out of date. Returns how many keys moved."""
    keys = []
    for table, coin_ids in changed.items():
        for coin_id in sorted(coin_ids):
            keys.append(generation_key(table, coin_id))
    if len(keys) == 0:
        return 0
    try:
        async with redis.pipeline(transaction=False) as pipe:
            for key in keys:
                pipe.incr(key)
            await pipe.execute()
    except (RedisError, OSError) as error:
        # The charts then refresh at their next bucket instead: late, not wrong forever.
        logger.warning("Chart cache generations not bumped (%s).", type(error).__name__)
        return 0
    return len(keys)


# --------------------------------------------------------------------------- sparklines

SPARKLINE_HOURS = 168
# At least this many of the 168 hours: otherwise CoinGecko's (or the seed's) stays.
SPARKLINE_MIN_POINTS = 150


async def refresh_sparklines(db: AsyncSession, now: datetime) -> int:
    """
    Every coin's 7-day sparkline from its last 168 closed hours (the closes,
    as floats: points to draw). Coins with too few hours keep theirs.
    """
    this_hour = floor_to(now, HOUR)
    rows = await db.execute(
        text(
            """
            SELECT coin_id, array_agg(CAST(close AS double precision) ORDER BY bucket_start) AS closes
            FROM candles_1h
            WHERE bucket_start >= :start AND bucket_start < :end
            GROUP BY coin_id
            HAVING count(*) >= :minimum
            """
        ),
        {"start": this_hour - SPARKLINE_HOURS * HOUR, "end": this_hour, "minimum": SPARKLINE_MIN_POINTS},
    )
    updated = 0
    for coin_id, closes in rows.all():
        result = await db.execute(
            update(Coin)
            .where(Coin.id == coin_id)
            .where((Coin.sparkline_7d != closes) | (Coin.sparkline_source != "candles"))
            .values(sparkline_7d=closes, sparkline_source="candles")
        )
        updated = updated + result.rowcount
    await db.commit()
    return updated
