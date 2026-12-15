"""
Phase 5, the ingester's side: the minute upsert (the merge rule in SQL),
final minutes left alone, the 24 h reference, the partition guard, and the
leader building candles from the prices it accepts.
"""

import asyncio
from collections.abc import AsyncIterator
from datetime import date, datetime, timedelta
from decimal import Decimal

import pytest
from sqlalchemy import select, text, update

from app.ingester.candle_store import PartitionGuard, load_reference_24h, save_candles
from app.ingester.engine import MarketEngine
from app.market.candles import CandleBuilder, PartialCandle
from app.market.state import MarketState
from app.market.ticks import Tick
from app.models import LatestQuote, MinuteCandle
from app.services.candle_partitions import existing_partitions, partition_name
from tests.conftest import FROZEN_NOW, TestSessionLocal


def at(text_: str) -> datetime:
    return datetime.fromisoformat(text_)


def partial(open_: str, high: str, low: str, close: str, open_at: str, close_at: str,
            volume: str | None = None, coin_id: str = "bitcoin") -> PartialCandle:
    return PartialCandle(coin_id, at("2026-12-13T12:00:00+00:00"), Decimal(open_), Decimal(high), Decimal(low),
                         Decimal(close), at(open_at), at(close_at), None if volume is None else Decimal(volume))


async def minutes() -> list[MinuteCandle]:
    async with TestSessionLocal() as session:
        return list(await session.scalars(select(MinuteCandle).order_by(MinuteCandle.coin_id, MinuteCandle.bucket_start)))


@pytest.fixture
async def leader(make_lock, market):
    lock = make_lock()
    await lock.acquire()
    return lock


async def test_two_writes_of_one_minute_merge_whatever_their_order(leader):
    # The SECOND write holds the EARLIER open (a late tick, or the previous leader's last flush).
    await save_candles(leader, [partial("101", "105", "100", "104", "2026-12-13T12:00:20+00:00", "2026-12-13T12:00:40+00:00", "1.5")])
    await save_candles(leader, [partial("99", "102", "98", "100", "2026-12-13T12:00:05+00:00", "2026-12-13T12:00:30+00:00", None)])
    await save_candles(leader, [partial("103", "103", "103", "103", "2026-12-13T12:00:50+00:00", "2026-12-13T12:00:50+00:00", "0.5")])
    (row,) = await minutes()
    assert (row.open, row.high, row.low, row.close, row.volume) == (
        Decimal("99"), Decimal("105"), Decimal("98"), Decimal("103"), Decimal("2"))
    assert (row.open_at, row.close_at, row.final) == (
        at("2026-12-13T12:00:05+00:00"), at("2026-12-13T12:00:50+00:00"), False)


async def test_a_final_minute_is_never_changed_by_the_leader(leader):
    await save_candles(leader, [partial("100", "100", "100", "100", "2026-12-13T12:00:10+00:00", "2026-12-13T12:00:10+00:00")])
    async with TestSessionLocal() as session:
        await session.execute(update(MinuteCandle).values(close=Decimal("101"), high=Decimal("101"), final=True))
        await session.commit()
    await save_candles(leader, [partial("90", "500", "90", "500", "2026-12-13T12:00:01+00:00", "2026-12-13T12:00:59+00:00")])
    (row,) = await minutes()
    assert (row.open, row.high, row.low, row.close) == (Decimal("100"), Decimal("101"), Decimal("100"), Decimal("101"))


async def test_the_reference_is_the_last_minute_that_ended_24_hours_ago(leader):
    now = at("2026-12-13T12:00:30+00:00")
    rows = []
    for coin_id, bucket, close in [
        ("bitcoin", "2026-12-12T11:58:00+00:00", "90"),
        ("bitcoin", "2026-12-12T11:59:00+00:00", "95"),  # ended 12:00:00, before 12:00:30: the one
        ("bitcoin", "2026-12-12T12:00:00+00:00", "99"),  # still open 24 h ago: too new
        ("ethereum", "2026-12-12T11:40:00+00:00", "10"),  # 20 minutes older: too old, no reference
        ("solana", "2026-12-12T11:50:00+00:00", "5"),  # quiet coin, 10 minutes older: fine
    ]:
        start = at(bucket)
        rows.append(PartialCandle(coin_id, start, Decimal(close), Decimal(close), Decimal(close), Decimal(close), start, start))
    await save_candles(leader, rows)
    assert await load_reference_24h(leader, now) == {"bitcoin": Decimal("95"), "solana": Decimal("5")}


async def test_the_reference_beats_the_sources_own_24h_figure():
    builder = CandleBuilder()
    state = MarketState({"bitcoin"}, candles=builder)
    state.set_reference_24h({"bitcoin": Decimal("100")})
    state.apply(Tick("bitcoin", Decimal("110"), FROZEN_NOW, "coinbase", open_24h=Decimal("50")), FROZEN_NOW)
    assert state.quotes["bitcoin"].change_24h_pct == 10.0
    state.set_reference_24h({})
    state.apply(Tick("bitcoin", Decimal("110"), FROZEN_NOW + timedelta(seconds=1), "coinbase", open_24h=Decimal("50")), FROZEN_NOW)
    assert state.quotes["bitcoin"].change_24h_pct == 120.0  # no candle 24 h ago: the source's figure


async def test_only_prices_the_market_accepts_become_candles():
    builder = CandleBuilder()
    state = MarketState({"bitcoin"}, primary_sources={"bitcoin": "coinbase"}, candles=builder)
    t = FROZEN_NOW
    state.apply(Tick("bitcoin", Decimal("100"), t, "coinbase", size=Decimal("1")), t)
    state.apply(Tick("bitcoin", Decimal("100"), t + timedelta(seconds=1), "coinbase", is_repeat=True), t)  # a heartbeat
    state.apply(Tick("bitcoin", Decimal("300"), t + timedelta(seconds=2), "coinbase", size=Decimal("9")), t)  # a fat finger: held
    state.apply(Tick("bitcoin", Decimal("101"), t + timedelta(seconds=3), "coingecko"), t)  # a fallback while fresh
    state.apply(Tick("bitcoin", Decimal("102"), t + timedelta(seconds=4), "coinbase", size=Decimal("2")), t)  # drops the held one
    (candle,) = builder.take()
    assert (candle.open, candle.high, candle.low, candle.close, candle.volume) == (
        Decimal("100"), Decimal("102"), Decimal("100"), Decimal("102"), Decimal("3"))
    assert builder.prices == 2


async def test_a_price_already_old_when_it_arrives_becomes_a_quote_but_not_a_candle():
    """Found live: MATIC's CoinGecko price, frozen since February, made a February candle."""
    builder = CandleBuilder()
    state = MarketState({"matic-network"}, candles=builder)
    february = datetime.fromisoformat("2026-02-03T01:57:00+00:00")
    assert state.apply(Tick("matic-network", Decimal("0.126"), february, "coingecko"), FROZEN_NOW)
    assert state.quotes["matic-network"].price == Decimal("0.126")
    assert builder.take() == [] and state.candles_too_old == 1


async def test_the_guard_creates_a_missing_day_and_tomorrow_before_any_write(leader):
    far = date(2027, 3, 1)
    names = [partition_name(far), partition_name(far + timedelta(days=1))]
    guard = PartitionGuard(TestSessionLocal)
    try:
        await guard.ensure({far})
        async with TestSessionLocal() as session:
            assert set(names) <= await existing_partitions(session)
        start = datetime(2027, 3, 1, 23, 59, tzinfo=FROZEN_NOW.tzinfo)
        await save_candles(leader, [PartialCandle("bitcoin", start, Decimal("1"), Decimal("1"), Decimal("1"), Decimal("1"), start, start)])
        assert far in guard.ready and far + timedelta(days=1) in guard.ready
    finally:
        async with TestSessionLocal() as session:
            for name in names:
                await session.execute(text(f"DROP TABLE IF EXISTS {name}"))
            await session.commit()


class ScriptedFeed:
    name = "scripted"

    def __init__(self, ticks: list[Tick]):
        self._ticks = ticks

    async def ticks(self) -> AsyncIterator[Tick]:
        for tick in self._ticks:
            yield tick
        await asyncio.Event().wait()


async def test_the_leader_writes_minutes_and_measures_the_24h_change_against_them(leader, redis):
    # Yesterday's Bitcoin minute: the reference.
    yesterday = FROZEN_NOW - timedelta(hours=24, minutes=1, seconds=30)
    start = yesterday.replace(second=0, microsecond=0)
    await save_candles(leader, [PartialCandle("bitcoin", start, Decimal("60000"), Decimal("60000"), Decimal("60000"),
                                              Decimal("60000"), start, start)])
    # Real prices (a real price replaces the seed's whatever the times), one
    # in the minute before the frozen clock, one 20 s after it (a tick more
    # than 30 s ahead of our clock would be refused).
    ticks = [
        Tick("bitcoin", Decimal("66000"), FROZEN_NOW - timedelta(seconds=40), "coinbase", size=Decimal("1")),
        Tick("bitcoin", Decimal("66600"), FROZEN_NOW + timedelta(seconds=20), "coinbase", size=Decimal("1")),
    ]
    engine = MarketEngine(leader, redis, lambda catalogue, state: ScriptedFeed(ticks), publish_interval_seconds=0.05,
                          persist_interval_seconds=0.1, check_interval_seconds=0.05,
                          partition_guard=PartitionGuard(TestSessionLocal))
    stop = asyncio.Event()
    running = asyncio.create_task(engine.run(stop))
    async with asyncio.timeout(5):
        while len(await minutes()) < 3:
            await asyncio.sleep(0.05)
    stop.set()
    await asyncio.wait_for(running, 5)

    rows = await minutes()
    today = [row for row in rows if row.bucket_start >= FROZEN_NOW - timedelta(hours=1)]
    assert [(row.bucket_start.minute, row.open, row.close, row.volume) for row in today] == [
        (59, Decimal("66000"), Decimal("66000"), Decimal("1")), (0, Decimal("66600"), Decimal("66600"), Decimal("1"))]
    async with TestSessionLocal() as session:
        bitcoin = await session.get(LatestQuote, "bitcoin")
    assert bitcoin.change_24h_pct == 11.0  # 66600 against 60000 (the seed's own figure was 2.41)
