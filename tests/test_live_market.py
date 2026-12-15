"""
The LIVE market end to end (Phase 3): the leader's engine running the real
CoinbaseFeed against a fake exchange (a WebSocket server on 127.0.0.1) and
the real PollingFeed against a fake CoinGecko (httpx.MockTransport), with the
real test PostgreSQL and Redis in between.

    fake exchange --ws--> CoinbaseFeed --+
                                         +--> CombinedFeed -> MarketState -> Redis
    fake CoinGecko --http--> PollingFeed-+

These tests run on REAL time (not the frozen clock): staleness and fallback
are about how much time has passed. The market is seeded BEFORE the real
clock starts (the fixture order in each signature), so the seed's prices are
a day old: stale, so the first live prices are believed at once.
"""

import asyncio
import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import httpx
import pytest
from sqlalchemy import delete

import app.core.clock as clock_module
from app.core.config import settings
from app.ingester import feeds
from app.ingester.engine import MarketEngine
from app.market.snapshot import read_snapshot
from app.models import CoinSource
from app.services.sources_refresh import refresh_sources
from tests.conftest import TestSessionLocal
from tests.test_coinbase_feed import FakeExchange, heartbeat, send, subscriptions, ticker

FIXTURES = Path(__file__).parent / "fixtures" / "upstream"
PRODUCTS = json.loads((FIXTURES / "coinbase_products.json").read_text())


@pytest.fixture
def real_clock(monkeypatch):
    monkeypatch.setattr(clock_module, "utc_now", lambda: datetime.now(UTC))


def now_text() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


class FakeCoinGecko:
    """/simple/price for any ids: bitcoin at `bitcoin_price`, everything else at 1.5, updated NOW."""

    def __init__(self, bitcoin_price: str = "46680"):
        self.bitcoin_price = bitcoin_price
        self.calls = 0

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.calls = self.calls + 1
        updated = int(datetime.now(UTC).timestamp())
        body = {}
        for coin_id in request.url.params["ids"].split(","):
            price = self.bitcoin_price if coin_id == "bitcoin" else "1.5"
            body[coin_id] = {"usd": price, "usd_24h_change": 0.5, "last_updated_at": updated}
        # Numbers as JSON numbers, as CoinGecko sends them.
        return httpx.Response(200, content=json.dumps(body).replace('"usd": "', '"usd": ').replace('", "usd_24h', ', "usd_24h'))


@pytest.fixture
async def live_settings(monkeypatch, real_clock):
    monkeypatch.setattr(settings, "market_feed", "live")
    monkeypatch.setattr(settings, "poll_interval_seconds", 0.2)
    monkeypatch.setattr(settings, "coinbase_silence_seconds", 0.3)
    monkeypatch.setattr(settings, "reconnect_min_seconds", 0.01)
    monkeypatch.setattr(settings, "reconnect_max_seconds", 0.05)
    monkeypatch.setattr(settings, "coingecko_calls_per_minute", 500)


async def lead(lock, redis, coingecko: FakeCoinGecko, catalogue_check_seconds: float = 60):
    """Start leading with the live feeds. Returns (engine, task, stop, clients)."""
    live = feeds.open_live_clients(redis, coingecko_transport=httpx.MockTransport(coingecko))
    engine = MarketEngine(
        lock, redis, feeds.make_feed_factory(live),
        publish_interval_seconds=0.05, persist_interval_seconds=0.2, check_interval_seconds=0.1,
        primary_sources=feeds.primary_sources, catalogue_check_seconds=catalogue_check_seconds,
    )
    stop = asyncio.Event()
    task = asyncio.create_task(engine.run(stop))
    return engine, task, stop, live


async def until(redis, check, timeout: float = 5.0) -> dict:
    """Wait until check(snapshot quotes) is true; return the quotes."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while True:
        snapshot = await read_snapshot(redis)
        quotes = {}
        if snapshot is not None:
            for coin_id, entry in snapshot.quotes.items():
                quotes[coin_id] = entry
        if check(quotes):
            return quotes
        if loop.time() > deadline:
            raise AssertionError(f"timed out; bitcoin = {quotes.get('bitcoin')}")
        await asyncio.sleep(0.02)


async def stop_leading(task, stop, live):
    stop.set()
    await asyncio.wait_for(task, 5)
    await live.aclose()


@pytest.fixture
async def mapped(market):
    """coin_sources from the recorded product list: 26 coins on Coinbase."""
    async with TestSessionLocal() as session:
        await refresh_sources(session, PRODUCTS)


async def test_live_prices_flow_from_the_exchange_and_coingecko_into_redis(mapped, live_settings, make_lock, redis):
    async def exchange_script(connection):
        await send(
            connection,
            subscriptions("BTC-USD"),
            ticker("BTC-USD", "46683.95", 10, 500, time=now_text(), open_24h="47890.12"),
        )
        while True:
            await asyncio.sleep(0.1)
            await send(connection, heartbeat("BTC-USD", 10, time=now_text()))

    async with FakeExchange(exchange_script) as exchange:
        settings.coinbase_ws_url = exchange.url
        lock = make_lock()
        await lock.acquire()
        coingecko = FakeCoinGecko()
        engine, task, stop, live = await lead(lock, redis, coingecko)
        quotes = await until(redis, lambda q: q.get("bitcoin", {}).get("source") == "coinbase" and q.get("tron", {}).get("source") == "coingecko")
        await asyncio.sleep(0.5)  # CoinGecko keeps polling bitcoin too: it must not win
        quotes = await until(redis, lambda q: True)
        await stop_leading(task, stop, live)

    assert len(exchange.subscribes[0]["product_ids"]) == 26
    bitcoin = json.loads(quotes["bitcoin"]) if isinstance(quotes["bitcoin"], str) else quotes["bitcoin"]
    assert bitcoin["source"] == "coinbase"
    assert bitcoin["price"] == "46683.95"
    assert bitcoin["change24hPct"] == -2.52  # from Coinbase's open_24h
    # CoinGecko's bitcoin was refused while Coinbase was fresh: as a fallback,
    # or (its time is whole seconds, Coinbase's heartbeats keep moving ours)
    # as older than the price we hold.
    assert engine.state.ignored_fallback + engine.state.ignored_old > 0
    assert quotes["usd-coin"]["source"] == "coingecko"  # not on Coinbase: polled
    assert coingecko.calls >= 2


async def test_coingecko_takes_over_when_coinbase_goes_quiet_and_coinbase_takes_it_back(mapped, live_settings, make_lock, redis, monkeypatch):
    monkeypatch.setattr(settings, "quote_stale_seconds", 0.6)
    exchange_back = asyncio.Event()

    async def exchange_script(connection):
        if not exchange_back.is_set():
            # A trade, then nothing at all: the watchdog reconnects, again and again.
            await send(connection, subscriptions("BTC-USD"), ticker("BTC-USD", "46690", 10, 500, time=now_text()))
            await connection.wait_closed()
            return
        await send(connection, subscriptions("BTC-USD"), ticker("BTC-USD", "46700", 11, 600, time=now_text()))
        while True:
            await asyncio.sleep(0.1)
            await send(connection, heartbeat("BTC-USD", 11, time=now_text()))

    async with FakeExchange(exchange_script) as exchange:
        settings.coinbase_ws_url = exchange.url
        lock = make_lock()
        await lock.acquire()
        engine, task, stop, live = await lead(lock, redis, FakeCoinGecko(bitcoin_price="46680"))
        await until(redis, lambda q: q.get("bitcoin", {}).get("price") == "46690")
        # Coinbase's price goes stale after 0.6 s; CoinGecko's polled one takes over.
        taken_over = await until(redis, lambda q: q["bitcoin"]["source"] == "coingecko")
        exchange_back.set()
        taken_back = await until(redis, lambda q: q["bitcoin"]["source"] == "coinbase" and q["bitcoin"]["price"] == "46700")
        await stop_leading(task, stop, live)

    assert taken_over["bitcoin"]["price"] == "46680"
    assert taken_back["bitcoin"]["price"] == "46700"
    assert engine.state.jumps_held == 0  # 46690 -> 46680 -> 46700: ordinary moves


async def test_a_new_source_goes_live_without_a_restart(market, live_settings, make_lock, redis):
    """No coin_sources yet: everything is polled. The worker maps Bitcoin; within a check it's live."""
    async def exchange_script(connection):
        await send(connection, subscriptions("BTC-USD"), ticker("BTC-USD", "46681.5", 10, 500, time=now_text()))
        while True:
            await asyncio.sleep(0.1)
            await send(connection, heartbeat("BTC-USD", 10, time=now_text()))

    async with FakeExchange(exchange_script) as exchange:
        settings.coinbase_ws_url = exchange.url
        lock = make_lock()
        await lock.acquire()
        engine, task, stop, live = await lead(lock, redis, FakeCoinGecko(), catalogue_check_seconds=0.2)
        await until(redis, lambda q: q.get("bitcoin", {}).get("source") == "coingecko")
        assert exchange.connections == 0  # nothing mapped to Coinbase yet

        async with TestSessionLocal() as session:
            session.add(CoinSource(coin_id="bitcoin", venue="coinbase", product_id="BTC-USD", priority=1))
            session.add(CoinSource(coin_id="bitcoin", venue="coingecko", product_id="bitcoin", priority=2))
            await session.commit()
        quotes = await until(redis, lambda q: q["bitcoin"]["source"] == "coinbase")
        assert engine.feed_rebuilds == 1
        assert exchange.subscribes[0]["product_ids"] == ["BTC-USD"]

        # The mapping is removed again (the product was delisted): back to CoinGecko only.
        async with TestSessionLocal() as session:
            await session.execute(delete(CoinSource).where(CoinSource.venue == "coinbase"))
            await session.commit()
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 3
        while engine.feed_rebuilds < 2 and loop.time() < deadline:
            await asyncio.sleep(0.05)
        await stop_leading(task, stop, live)

    assert quotes["bitcoin"]["price"] == "46681.5"
    assert engine.feed_rebuilds == 2
    assert engine.feed.name == "coingecko"


async def test_the_quotes_are_saved_with_their_source(mapped, live_settings, make_lock, redis):
    from sqlalchemy import select

    from app.models import LatestQuote

    async def exchange_script(connection):
        await send(connection, subscriptions("BTC-USD"), ticker("BTC-USD", "46683.95", 10, 500, time=now_text(), open_24h="47890.12"))
        await connection.wait_closed()

    async with FakeExchange(exchange_script) as exchange:
        settings.coinbase_ws_url = exchange.url
        lock = make_lock()
        await lock.acquire()
        engine, task, stop, live = await lead(lock, redis, FakeCoinGecko())
        await until(redis, lambda q: q.get("bitcoin", {}).get("source") == "coinbase")
        await stop_leading(task, stop, live)  # the final save

    async with TestSessionLocal() as session:
        row = await session.scalar(select(LatestQuote).where(LatestQuote.coin_id == "bitcoin"))
        tron = await session.scalar(select(LatestQuote).where(LatestQuote.coin_id == "tron"))
    assert (row.source, row.price) == ("coinbase", Decimal("46683.95"))
    assert tron.source == "coingecko"
    assert row.received_at >= row.quoted_at  # our clock after the exchange's: the feed's lag
