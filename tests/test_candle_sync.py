"""
Phase 5, the worker's candle jobs (app/services/candle_sync.py) against a
fake Coinbase and a fake CoinGecko (httpx.MockTransport): final minutes and
their classification, first-run history, resuming, one coin's failure,
CoinGecko's fills, roll-ups, sparklines, partitions, cache generations.
"""

import asyncio
import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import httpx
import pytest
from sqlalchemy import func, select, text
from sqlalchemy.exc import IntegrityError

from app.core.config import settings
from app.integrations.coinbase import CoinbaseCandles
from app.integrations.coingecko import CoinGeckoClient
from app.integrations.rate_limit import SharedBucket
from app.market.candles import DAY, HOUR, MINUTE, floor_to
from app.models import CandleSync, Coin, CoinSource, DayCandle, HourCandle, MinuteCandle
from app.services.candle_partitions import existing_partitions, maintain_partitions, partition_name
from app.services import candle_sync
from app.services.candle_sync import (
    SYNC_LOCK_KEY,
    bookmark,
    bump_generations,
    generation_key,
    refresh_sparklines,
    rollup,
    rollup_recent,
    sync_candles,
)
from app.services.catalogue_refresh import apply_market_entry
from tests.conftest import FROZEN_NOW, TestSessionLocal

BTC_LISTED = datetime(2025, 11, 9, tzinfo=UTC)  # 400 days before the frozen clock's day


def price_at(moment: datetime) -> Decimal:
    """The fake exchange's price: a slow, exact staircase (one cent per minute since the listing)."""
    minutes = int((moment - BTC_LISTED).total_seconds() // 60)
    return Decimal(60000) + Decimal(minutes) / 100


class FakeCoinbase:
    def __init__(self):
        self.calls: list[tuple[str, int, datetime, datetime]] = []
        self.failing: set[str] = set()
        # A pretend stopwatch: each call "takes" this long (Coinbase's real
        # candles calls take 2-4 s). See test_the_budget_stops_a_coin_between_pages.
        self.seconds_per_call = 0.0
        self.elapsed = 0.0
        self.quiet: set[tuple[str, datetime]] = set()  # (product, minute) in which nothing traded

    def monotonic(self) -> float:
        return self.elapsed

    def handle(self, request: httpx.Request) -> httpx.Response:
        product = request.url.path.split("/")[2]
        granularity = int(request.url.params["granularity"])
        start = datetime.fromisoformat(request.url.params["start"])
        end = datetime.fromisoformat(request.url.params["end"])  # inclusive, as Coinbase's
        self.calls.append((product, granularity, start, end))
        self.elapsed = self.elapsed + self.seconds_per_call
        if product in self.failing:
            return httpx.Response(500, text="oops")
        step = timedelta(seconds=granularity)
        rows = []
        moment = start
        while moment <= end:
            if (product, moment) in self.quiet:  # as Coinbase: flat, volume 0
                last = float(price_at(moment) - Decimal("0.01"))
                rows.append([int(moment.timestamp()), last, last, last, last, 0])
            elif moment >= BTC_LISTED:
                open_ = price_at(moment)
                close = price_at(moment + step) - Decimal("0.01")
                rows.append([int(moment.timestamp()), float(open_ - 1), float(close + 1), float(open_), float(close), 1.5])
            moment = moment + step
        rows.reverse()  # newest first, as Coinbase
        return httpx.Response(200, content=json.dumps(rows))


class FakeCoinGecko:
    def __init__(self):
        self.calls: list[tuple[str, int]] = []

    def handle(self, request: httpx.Request) -> httpx.Response:
        coin_id = request.url.path.split("/")[2]
        days = int(request.url.params["days"])
        self.calls.append((coin_id, days))
        now = FROZEN_NOW
        spacing = timedelta(days=1) if days > 90 else timedelta(hours=1)
        points = []
        moment = now - timedelta(days=days)
        while moment <= now:
            points.append([int(moment.timestamp() * 1000), 0.25])
            moment = moment + spacing
        return httpx.Response(200, json={"prices": points, "market_caps": [], "total_volumes": []})


@pytest.fixture
async def exchanges(redis, market):
    """bitcoin and ethereum on Coinbase, tron on CoinGecko only (the other seeded coins have no source)."""
    async with TestSessionLocal() as session:
        session.add_all([
            CoinSource(coin_id="bitcoin", venue="coinbase", product_id="BTC-USD", priority=1),
            CoinSource(coin_id="bitcoin", venue="coingecko", product_id="bitcoin", priority=2),
            CoinSource(coin_id="ethereum", venue="coinbase", product_id="ETH-USD", priority=1),
            CoinSource(coin_id="tron", venue="coingecko", product_id="tron", priority=2),
        ])
        await session.commit()
    coinbase = FakeCoinbase()
    coingecko = FakeCoinGecko()
    coinbase_client = CoinbaseCandles(
        httpx.AsyncClient(transport=httpx.MockTransport(coinbase.handle), base_url="https://coinbase.test"),
        SharedBucket(redis, "coinbase_rest", 10_000),
    )
    coingecko_client = CoinGeckoClient(
        httpx.AsyncClient(transport=httpx.MockTransport(coingecko.handle), base_url="https://coingecko.test"),
        SharedBucket(redis, "coingecko", 10_000),
    )
    yield coinbase, coingecko, coinbase_client, coingecko_client
    await coinbase_client.http.aclose()
    await coingecko_client.http.aclose()


async def run_sync(exchanges, now=FROZEN_NOW, budget=60.0):
    _, _, coinbase_client, coingecko_client = exchanges
    return await sync_candles(TestSessionLocal, coinbase_client, coingecko_client, now, budget)


async def count(model, coin_id: str) -> int:
    async with TestSessionLocal() as session:
        return await session.scalar(select(func.count()).select_from(model).where(model.coin_id == coin_id))


async def test_the_first_run_fetches_minutes_hours_and_every_day_and_classifies_ours(exchanges):
    coinbase = exchanges[0]
    end = floor_to(FROZEN_NOW, MINUTE) - MINUTE  # 11:59: the last minute that closed a minute ago
    same, different = end - 10 * MINUTE, end - 5 * MINUTE
    async with TestSessionLocal() as session:
        for start, close in [(same, price_at(same + MINUTE) - Decimal("0.01")), (different, Decimal("1"))]:
            exact = start == same
            session.add(MinuteCandle(coin_id="bitcoin", bucket_start=start,
                                     open=price_at(start) if exact else Decimal("1"),
                                     high=(close + 1) if exact else Decimal("1"),
                                     low=(price_at(start) - 1) if exact else Decimal("1"),
                                     close=close, volume=Decimal("1.5") if exact else None,
                                     open_at=start, close_at=start))
        await session.commit()

    report = await run_sync(exchanges)

    assert report.errors == [] and not report.out_of_time
    bitcoin_calls = [call for call in coinbase.calls if call[0] == "BTC-USD"]
    by_granularity = {60: 0, 3600: 0, 86_400: 0}
    for call in bitcoin_calls:
        by_granularity[call[1]] = by_granularity[call[1]] + 1
    # 1,440 minutes in pages of 300; 744 hours; days back to the listing + one empty page.
    assert by_granularity == {60: 5, 3600: 3, 86_400: 3}
    assert await count(MinuteCandle, "bitcoin") == 1440
    assert await count(HourCandle, "bitcoin") == 31 * 24
    assert await count(DayCandle, "bitcoin") >= 400
    assert (report.minutes_filled, report.minutes_corrected, report.minutes_confirmed) == (2 * 1440 - 2, 1, 1)

    async with TestSessionLocal() as session:
        mark = await session.get(CandleSync, ("bitcoin", "1m"))
        assert mark.synced_until == end
        days = await session.get(CandleSync, ("bitcoin", "1d"))
        assert days.history_done is True
        oldest = await session.scalar(select(func.min(DayCandle.bucket_start)).where(DayCandle.coin_id == "bitcoin"))
        assert oldest == BTC_LISTED
        corrected = await session.get(MinuteCandle, ("bitcoin", different))
        assert corrected.final is True and corrected.open == price_at(different)
    assert report.changed["1m"] == {"bitcoin", "ethereum"}


async def test_the_next_run_asks_only_for_the_minutes_closed_since(exchanges):
    coinbase = exchanges[0]
    await run_sync(exchanges)
    coinbase.calls.clear()
    report = await run_sync(exchanges, now=FROZEN_NOW + timedelta(minutes=5))
    # Sorted: coins are synced four at a time, so their calls interleave.
    assert sorted((call[0], call[1]) for call in coinbase.calls) == [("BTC-USD", 60), ("ETH-USD", 60)]
    assert report.minutes_filled == 10  # 11:59 .. 12:03, two coins
    assert await count(MinuteCandle, "bitcoin") == 1445


async def test_a_minute_in_which_nothing_traded_is_quiet_not_a_gap(exchanges):
    """Found live: Coinbase's flat zero-volume minutes were all counted as gaps."""
    coinbase = exchanges[0]
    await run_sync(exchanges)
    quiet_minute = floor_to(FROZEN_NOW, MINUTE) + MINUTE  # closed by the next run
    coinbase.quiet.add(("BTC-USD", quiet_minute))
    report = await run_sync(exchanges, now=FROZEN_NOW + timedelta(minutes=5))
    assert (report.minutes_filled, report.minutes_quiet) == (9, 1)
    assert "9 filled, 1 quiet" in str(report)
    async with TestSessionLocal() as session:
        stored = await session.get(MinuteCandle, ("bitcoin", quiet_minute))
        assert stored.volume == 0 and stored.open == stored.close  # written all the same: a continuous chart


async def test_a_run_out_of_time_loses_nothing_and_the_next_one_continues(exchanges):
    report = await run_sync(exchanges, budget=0)
    assert report.out_of_time and report.calls == 0
    report = await run_sync(exchanges)
    assert not report.out_of_time
    assert await count(MinuteCandle, "bitcoin") == 1440


async def test_the_budget_stops_a_coin_between_pages_and_the_next_run_continues(exchanges, monkeypatch):
    """The budget is checked before every page, not only before every coin: one coin's
    first-run history (hundreds of slow calls) must not hold the run past its budget."""
    coinbase = exchanges[0]
    monkeypatch.setattr("app.services.candle_sync.time", coinbase)  # time.monotonic() = the fake's stopwatch
    coinbase.seconds_per_call = 30
    report = await run_sync(exchanges, budget=45)  # room for about one page each
    assert report.out_of_time
    fetched = 0
    for coin_id in ("bitcoin", "ethereum"):
        minutes = await count(MinuteCandle, coin_id)
        assert minutes < 1440 and minutes % 300 == 0  # whole pages, never all five
        fetched = fetched + minutes
    # At least one page in all. Which coin got it depends on who reached the
    # exchange first: a coin that starts after the budget is spent gets none.
    assert fetched >= 300
    coinbase.seconds_per_call = 0
    report = await run_sync(exchanges)
    assert not report.out_of_time
    assert await count(MinuteCandle, "bitcoin") == 1440 and await count(MinuteCandle, "ethereum") == 1440


async def test_a_second_sync_skips_while_one_is_running(exchanges):
    """Found live: the startup sync and the first cron sync overlapped and both failed."""
    coinbase = exchanges[0]
    async with TestSessionLocal() as holder:  # "another worker's sync" holds the lock
        assert await holder.scalar(text("SELECT pg_try_advisory_lock(:key)"), {"key": SYNC_LOCK_KEY})
        report = await run_sync(exchanges)
        assert report.skipped and report.calls == 0 and coinbase.calls == []
        assert str(report) == "skipped: another sync is running"
        await holder.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": SYNC_LOCK_KEY})
    report = await run_sync(exchanges)
    assert not report.skipped and await count(MinuteCandle, "bitcoin") == 1440
    report = await run_sync(exchanges)  # the lock was released after the run, not kept
    assert not report.skipped


async def test_two_writers_creating_one_bookmark_both_get_the_row(exchanges):
    async with TestSessionLocal() as first, TestSessionLocal() as second:
        mine = await bookmark(first, "bitcoin", "1m", "coinbase")  # inserted, not committed yet
        theirs = asyncio.create_task(bookmark(second, "bitcoin", "1m", "coinbase"))  # waits on that row
        await asyncio.sleep(0.2)
        assert not theirs.done()
        await first.commit()
        row = await asyncio.wait_for(theirs, timeout=5)  # no duplicate-key error: DO NOTHING, then read
        assert (row.coin_id, row.resolution, row.venue) == (mine.coin_id, mine.resolution, mine.venue)
        await second.commit()


async def test_a_database_error_is_one_coins_error(exchanges, monkeypatch):
    real = candle_sync.write_final_minutes

    async def failing_for_bitcoin(db, coin_id, candles, report):
        if coin_id == "bitcoin":
            raise IntegrityError("INSERT ...", {}, Exception("duplicate key"))
        await real(db, coin_id, candles, report)

    monkeypatch.setattr(candle_sync, "write_final_minutes", failing_for_bitcoin)
    report = await run_sync(exchanges)
    assert len(report.errors) == 1 and report.errors[0].startswith("bitcoin: IntegrityError")
    assert await count(MinuteCandle, "ethereum") == 1440


async def test_one_coins_failure_doesnt_stop_the_others(exchanges):
    coinbase = exchanges[0]
    coinbase.failing.add("BTC-USD")
    report = await run_sync(exchanges)
    assert len(report.errors) == 1 and report.errors[0].startswith("bitcoin: ")
    assert await count(MinuteCandle, "bitcoin") == 0
    assert await count(MinuteCandle, "ethereum") == 1440


async def test_coingecko_coins_get_hours_and_days_without_overwriting_our_own(exchanges):
    coingecko = exchanges[1]
    own_hour = floor_to(FROZEN_NOW, HOUR) - 2 * HOUR
    async with TestSessionLocal() as session:
        session.add(HourCandle(coin_id="tron", bucket_start=own_hour, open=Decimal("0.3"), high=Decimal("0.3"),
                               low=Decimal("0.3"), close=Decimal("0.3"), volume=None))
        await session.commit()
    await run_sync(exchanges)
    assert sorted(coingecko.calls) == [("tron", 31), ("tron", 365)]
    async with TestSessionLocal() as session:
        kept = await session.get(HourCandle, ("tron", own_hour))
        assert kept.close == Decimal("0.3")  # our roll-up beats a price point
        newest = await session.scalar(select(func.max(HourCandle.bucket_start)).where(HourCandle.coin_id == "tron"))
        assert newest == floor_to(FROZEN_NOW, HOUR) - HOUR  # closed hours only
    assert await count(DayCandle, "tron") == 365

    coingecko.calls.clear()
    await run_sync(exchanges, now=FROZEN_NOW + timedelta(minutes=5))
    assert coingecko.calls == []  # the same hour: nothing to ask
    await run_sync(exchanges, now=FROZEN_NOW + timedelta(hours=1))
    assert coingecko.calls == [("tron", 2)]  # then once an hour, two days back


async def add_minute(session, coin_id: str, start: datetime, open_: str, high: str, low: str, close: str, volume: str | None):
    session.add(MinuteCandle(coin_id=coin_id, bucket_start=start, open=Decimal(open_), high=Decimal(high),
                             low=Decimal(low), close=Decimal(close), volume=None if volume is None else Decimal(volume),
                             open_at=start, close_at=start))


async def test_rollups_recompute_hours_and_days_and_report_only_real_changes(market):
    hour = floor_to(FROZEN_NOW, HOUR) - HOUR  # 11:00
    async with TestSessionLocal() as session:
        await add_minute(session, "bitcoin", hour + 5 * MINUTE, "10", "12", "9", "11", "1")
        await add_minute(session, "bitcoin", hour + 30 * MINUTE, "11", "15", "11", "14", None)
        await add_minute(session, "bitcoin", hour + 59 * MINUTE, "14", "14", "8", "13", "2")
        await add_minute(session, "bitcoin", hour + 60 * MINUTE, "99", "99", "99", "99", None)  # 12:00: still open
        await session.commit()
        changed = await rollup_recent(session, FROZEN_NOW)
        assert changed == {"1h": {"bitcoin"}, "1d": set()}  # today isn't closed: no day yet
        row = await session.get(HourCandle, ("bitcoin", hour))
        assert (row.open, row.high, row.low, row.close, row.volume) == (
            Decimal("10"), Decimal("15"), Decimal("8"), Decimal("13"), Decimal("3"))
        assert await session.get(HourCandle, ("bitcoin", hour + HOUR)) is None

        # Nothing changed: nothing reported (no cache is invalidated for nothing).
        assert await rollup_recent(session, FROZEN_NOW) == {"1h": set(), "1d": set()}

        # A minute is corrected: the hour follows, and the day that holds it.
        await session.execute(text("UPDATE candles_1m SET low = 7 WHERE bucket_start = :b"), {"b": hour + 59 * MINUTE})
        changed = await rollup(session, hour, hour + HOUR)
        assert changed == {"1h": {"bitcoin"}, "1d": {"bitcoin"}}
        day = await session.get(DayCandle, ("bitcoin", floor_to(hour, DAY)))
        assert day.low == Decimal("7")


async def test_sparklines_come_from_hours_when_a_week_is_there_and_coingecko_stops_overwriting(market):
    this_hour = floor_to(FROZEN_NOW, HOUR)
    async with TestSessionLocal() as session:
        for index in range(160):
            start = this_hour - (160 - index) * HOUR
            value = Decimal(60000 + index)
            session.add(HourCandle(coin_id="bitcoin", bucket_start=start, open=value, high=value, low=value, close=value, volume=None))
        for index in range(20):  # ethereum: not enough hours
            start = this_hour - (20 - index) * HOUR
            session.add(HourCandle(coin_id="ethereum", bucket_start=start, open=Decimal(1), high=Decimal(1),
                                   low=Decimal(1), close=Decimal(1), volume=None))
        await session.commit()
        assert await refresh_sparklines(session, FROZEN_NOW) == 1
        assert await refresh_sparklines(session, FROZEN_NOW) == 0  # unchanged: no write
        bitcoin = await session.get(Coin, "bitcoin")
        ethereum = await session.get(Coin, "ethereum")
        assert bitcoin.sparkline_source == "candles" and len(bitcoin.sparkline_7d) == 160
        assert bitcoin.sparkline_7d[0] == 60000.0 and bitcoin.sparkline_7d[-1] == 60159.0
        assert ethereum.sparkline_source == "seed"

        coingecko_entry = {"sparkline_in_7d": {"price": [1.0, 2.0, 3.0]}}
        apply_market_entry(bitcoin, coingecko_entry)
        apply_market_entry(ethereum, coingecko_entry)
        assert bitcoin.sparkline_7d[-1] == 60159.0
        assert (ethereum.sparkline_7d, ethereum.sparkline_source) == ([1.0, 2.0, 3.0], "coingecko")


async def test_partitions_are_kept_ahead_and_old_days_are_dropped(monkeypatch):
    monkeypatch.setattr(settings, "candle_minute_retention_days", 30)
    old = FROZEN_NOW.date() - timedelta(days=40)
    async with TestSessionLocal() as session:
        await session.execute(text(f"CREATE TABLE {partition_name(old)} (LIKE candles_1m INCLUDING DEFAULTS INCLUDING CONSTRAINTS)"))
        start, end = datetime(old.year, old.month, old.day, tzinfo=UTC), datetime(old.year, old.month, old.day, tzinfo=UTC) + DAY
        await session.execute(text(f"ALTER TABLE candles_1m ATTACH PARTITION {partition_name(old)} "
                                   f"FOR VALUES FROM ('{start.isoformat()}') TO ('{end.isoformat()}')"))
        await session.commit()
        created, dropped = await maintain_partitions(session, FROZEN_NOW.date())
        await session.commit()
        names = await existing_partitions(session)
    assert dropped == [partition_name(old)]
    assert partition_name(FROZEN_NOW.date() + timedelta(days=3)) in names
    assert partition_name(old) not in names
    # The partitions it created for the 30-day window are left for the other tests.
    del created


async def test_only_changed_coins_get_a_new_cache_generation(redis):
    assert await bump_generations(redis, {"1m": {"bitcoin"}, "1h": set(), "1d": {"bitcoin", "solana"}}) == 3
    await bump_generations(redis, {"1m": {"bitcoin"}})
    assert await redis.get(generation_key("1m", "bitcoin")) == "2"
    assert await redis.get(generation_key("1d", "solana")) == "1"
    assert await redis.get(generation_key("1h", "bitcoin")) is None
