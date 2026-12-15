"""
CoinbaseFeed (app/market/coinbase_feed.py), never against the internet:
  - 10 s of Coinbase's real feed, recorded on 2026-12-14, replayed message by
    message (tests/fixtures/upstream/coinbase_feed_10s.jsonl);
  - a FAKE exchange: a real WebSocket server on 127.0.0.1 that speaks
    Coinbase's messages and misbehaves on purpose (drops the connection,
    goes silent, loses a trade, isn't there at all).
"""

import asyncio
import base64
import hashlib
import json
import random
import socket
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest
import websockets

from app.market.coinbase_feed import CoinbaseFeed, backoff_seconds

FIXTURES = Path(__file__).parent / "fixtures" / "upstream"
NOW = datetime(2026, 12, 14, 17, 53, 10, tzinfo=UTC)
PRODUCTS = {"BTC-USD": "bitcoin", "ETH-USD": "ethereum"}


def ticker(product: str, price: str, trade_id: int, sequence: int, time: str = "2026-12-14T17:53:01.000000Z", open_24h: str = "100") -> dict:
    return {
        "type": "ticker", "product_id": product, "price": price, "open_24h": open_24h,
        "time": time, "trade_id": trade_id, "sequence": sequence,
    }


def heartbeat(product: str, last_trade_id: int, time: str = "2026-12-14T17:53:02.000000Z") -> dict:
    return {"type": "heartbeat", "product_id": product, "last_trade_id": last_trade_id, "sequence": 1, "time": time}


def subscriptions(*products: str) -> dict:
    return {"type": "subscriptions", "channels": [{"name": "ticker", "product_ids": list(products)}, {"name": "heartbeat", "product_ids": list(products)}]}


def make_feed(url: str = "ws://127.0.0.1:1", **options) -> CoinbaseFeed:
    settings = {"silence_seconds": 0.3, "reconnect_min_seconds": 0.01, "reconnect_max_seconds": 0.05, "rng": random.Random(7)}
    settings.update(options)
    return CoinbaseFeed(PRODUCTS, url, **settings)


# --- The recording -----------------------------------------------------------------


def test_ten_seconds_of_the_real_feed_become_ticks_without_a_gap():
    messages = []
    for line in (FIXTURES / "coinbase_feed_10s.jsonl").read_text().splitlines():
        messages.append(json.loads(line))
    products = {}
    for message in messages:
        if message.get("product_id"):
            products[message["product_id"]] = message["product_id"].split("-")[0].lower()
    feed = CoinbaseFeed(products, "wss://unused")

    ticks = []
    for message in messages:
        ticks.extend(feed.handle(message, NOW))

    tickers = [m for m in messages if m["type"] == "ticker"]
    assert feed.tickers == len(tickers)  # every trade became a tick
    assert (feed.gaps, feed.out_of_order) == (0, 0)  # 10 s, nothing lost or reordered
    assert feed.repeats > 100  # quiet coins confirmed every second
    assert len(products) == 26
    first = [t for t in ticks if not t.is_repeat][0]
    assert first.price == Decimal(tickers[0]["price"])  # the exact text, as Decimal
    assert first.open_24h == Decimal(tickers[0]["open_24h"])
    assert first.source == "coinbase"
    assert first.exchange_time == datetime.fromisoformat(tickers[0]["time"])
    # Every product's first tick arrived (the snapshot tickers after subscribing).
    assert {t.coin_id for t in ticks if not t.is_repeat} == set(products.values())


# --- One message at a time ---------------------------------------------------------


def test_a_heartbeat_for_the_trade_we_have_is_a_repeat():
    feed = make_feed()
    [trade] = feed.handle(ticker("BTC-USD", "46683.95", 10, 500), NOW)
    [repeat] = feed.handle(heartbeat("BTC-USD", 10), NOW)
    assert repeat.is_repeat and not trade.is_repeat
    assert repeat.price == Decimal("46683.95")
    assert repeat.exchange_time == datetime(2026, 12, 14, 17, 53, 2, tzinfo=UTC)
    assert feed.handle(heartbeat("ETH-USD", 99), NOW) == []  # no trade seen yet: nothing to confirm


def test_a_duplicate_or_late_ticker_is_dropped():
    feed = make_feed()
    assert len(feed.handle(ticker("BTC-USD", "100", 10, 500), NOW)) == 1
    assert feed.handle(ticker("BTC-USD", "99", 9, 480), NOW) == []  # late
    assert feed.handle(ticker("BTC-USD", "100", 10, 500), NOW) == []  # duplicate
    assert len(feed.handle(ticker("BTC-USD", "101", 11, 9000), NOW)) == 1  # a big jump in sequence is normal
    assert feed.out_of_order == 2


def test_a_heartbeat_naming_a_newer_trade_is_a_gap_fetched_once():
    async def fetch(product_id):
        return {}

    feed = make_feed(fetch_ticker=fetch)
    feed.handle(ticker("BTC-USD", "100", 10, 500), NOW)
    assert feed.handle(heartbeat("BTC-USD", 12), NOW) == []
    assert feed.handle(heartbeat("BTC-USD", 12), NOW) == []
    assert feed.gaps == 2
    assert feed._to_refetch == ["BTC-USD"]  # asked once: at most every 30 s per product


async def test_a_refetched_trade_is_used_only_when_it_is_newer_than_ours():
    answers = [
        {"price": "99", "trade_id": 10, "time": "2026-12-14T17:53:00.000000Z"},  # what we already have
        {"price": "101", "trade_id": 12, "time": "2026-12-14T17:53:05.000000Z"},  # the missed trade
    ]

    async def fetch(product_id):
        return answers.pop(0)

    feed = make_feed(fetch_ticker=fetch)
    feed.handle(ticker("BTC-USD", "100", 10, 500), NOW)
    assert await feed._refetch("BTC-USD") is None  # a ticker got there first: never go back
    recovered = await feed._refetch("BTC-USD")
    assert (recovered.coin_id, recovered.price) == ("bitcoin", Decimal("101"))
    assert feed.recovered == 1


def test_refused_products_errors_and_unknown_messages():
    feed = make_feed()
    assert feed.handle({"type": "error", "message": "Failed to subscribe", "reason": "ETH-USD is delisted"}, NOW) == []
    assert feed.handle(subscriptions("BTC-USD"), NOW) == []
    assert feed.refused == {"ETH-USD"}
    assert feed.handle({"type": "status", "products": []}, NOW) == []  # unknown type: ignored
    assert feed.handle(ticker("BTC-USD", "not-a-price", 1, 1), NOW) == []
    assert feed.handle(ticker("DOGE-USD", "0.1", 1, 1), NOW) == []  # not ours


def test_backoff_is_full_jitter_and_capped():
    rng = random.Random(1)
    for attempt in range(12):
        delay = backoff_seconds(attempt, 0.5, 30, rng)
        assert 0 <= delay <= min(30, 0.5 * 2**attempt)
    delays = [backoff_seconds(10, 0.5, 30, rng) for _ in range(200)]
    assert max(delays) > 20 and min(delays) < 5  # spread out, not all at the cap


# --- A fake exchange ---------------------------------------------------------------


class FakeExchange:
    """
    A Coinbase-shaped WebSocket server. Connection n plays scripts[n] (the
    last one again for every later connection). A script gets the connection
    after the client's subscribe message, which is kept in `subscribes`.
    """

    def __init__(self, *scripts, port: int = 0):
        self.scripts = scripts
        self.port = port
        self.connections = 0
        self.subscribes = []

    async def __aenter__(self):
        self.server = await websockets.serve(self._handle, "127.0.0.1", self.port)
        self.port = self.server.sockets[0].getsockname()[1]
        self.url = f"ws://127.0.0.1:{self.port}"
        return self

    async def __aexit__(self, *exc):
        self.server.close()
        await self.server.wait_closed()

    async def _handle(self, connection):
        index = self.connections
        self.connections = self.connections + 1
        self.subscribes.append(json.loads(await connection.recv()))
        script = self.scripts[min(index, len(self.scripts) - 1)]
        try:
            await script(connection)
        except websockets.ConnectionClosed:
            pass


async def send(connection, *messages):
    for message in messages:
        await connection.send(json.dumps(message))


async def stay_open(connection):
    """Keep the connection until the client or the server's shutdown closes it."""
    await connection.wait_closed()


async def take(feed: CoinbaseFeed, count: int, timeout: float = 5.0, real_only: bool = True) -> list:
    """The feed's next `count` ticks (repeats skipped unless real_only=False)."""
    result = []
    stream = feed.ticks()
    try:
        async with asyncio.timeout(timeout):
            async for tick in stream:
                if real_only and tick.is_repeat:
                    continue
                result.append(tick)
                if len(result) == count:
                    break
    finally:
        await stream.aclose()
    return result


async def test_it_subscribes_to_ticker_and_heartbeat_and_streams_trades():
    async def script(connection):
        await send(connection, subscriptions("BTC-USD", "ETH-USD"), ticker("BTC-USD", "46683.95", 10, 500), heartbeat("BTC-USD", 10))
        await stay_open(connection)

    async with FakeExchange(script) as exchange:
        feed = make_feed(exchange.url)
        ticks = await take(feed, 2, real_only=False)
    assert exchange.subscribes == [{"type": "subscribe", "product_ids": ["BTC-USD", "ETH-USD"], "channels": ["ticker", "heartbeat"]}]
    assert [(t.coin_id, t.price, t.is_repeat) for t in ticks] == [("bitcoin", Decimal("46683.95"), False), ("bitcoin", Decimal("46683.95"), True)]


async def test_a_dropped_connection_reconnects_and_subscribes_again():
    async def first(connection):
        await send(connection, subscriptions("BTC-USD"), ticker("BTC-USD", "100", 10, 500))
        await connection.close()  # the exchange drops us

    async def second(connection):
        # A new connection starts with the snapshot ticker again.
        await send(connection, subscriptions("BTC-USD"), ticker("BTC-USD", "101", 11, 600))
        await stay_open(connection)

    async with FakeExchange(first, second) as exchange:
        feed = make_feed(exchange.url)
        ticks = await take(feed, 2)
    assert [t.price for t in ticks] == [Decimal("100"), Decimal("101")]
    assert exchange.connections == 2 and len(exchange.subscribes) == 2
    assert (feed.connects, feed.disconnects) == (2, 1)


async def test_a_silent_connection_is_closed_by_the_watchdog():
    """TCP still 'connected', nothing arriving: dead all the same."""
    async def silent(connection):
        await send(connection, subscriptions("BTC-USD"), ticker("BTC-USD", "100", 10, 500))
        await stay_open(connection)  # ... and never another word

    async def healthy(connection):
        await send(connection, subscriptions("BTC-USD"), ticker("BTC-USD", "100.5", 11, 600))
        await stay_open(connection)

    async with FakeExchange(silent, healthy) as exchange:
        feed = make_feed(exchange.url, silence_seconds=0.2)
        loop = asyncio.get_running_loop()
        started = loop.time()
        ticks = await take(feed, 2)
        elapsed = loop.time() - started
    assert [t.price for t in ticks] == [Decimal("100"), Decimal("100.5")]
    assert 0.2 <= elapsed < 1.5  # the watchdog's 0.2 s + a jittered backoff of at most 0.05 s
    assert feed.disconnects == 1


# The WebSocket handshake's fixed key suffix (RFC 6455).
WEBSOCKET_GUID = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


async def test_a_dead_peer_delays_neither_the_reconnect_nor_the_stop():
    """
    Found in the live check: a peer that's really dead never answers our
    close frame, and websockets waits 10 s for that answer by default. That
    added 10 s to every reconnect after the watchdog fired (5 s of silence
    became 15 s without prices) and to every shutdown.

    The fake exchange above can't show it (its server always answers a
    close), so this one is raw TCP: it accepts the WebSocket handshake, then
    never sends or reads another byte, like a machine that vanished.
    """
    connections = []
    vanish = asyncio.Event()

    async def half_dead(reader, writer):
        connections.append(writer)
        request = await reader.readuntil(b"\r\n\r\n")
        key = b""
        for line in request.split(b"\r\n"):
            if line.lower().startswith(b"sec-websocket-key:"):
                key = line.split(b":", 1)[1].strip()
        accept = base64.b64encode(hashlib.sha1(key + WEBSOCKET_GUID).digest())
        writer.write(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + accept + b"\r\n\r\n")
        await writer.drain()
        await vanish.wait()  # ... and never another word
        writer.close()

    server = await asyncio.start_server(half_dead, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    feed = make_feed(f"ws://127.0.0.1:{port}", silence_seconds=0.2)
    waiting = asyncio.create_task(anext(feed.ticks()))  # no tick will ever come
    loop = asyncio.get_running_loop()
    try:
        started = loop.time()
        async with asyncio.timeout(4):  # fail fast instead of waiting 10 s per close
            while len(connections) < 2:
                await asyncio.sleep(0.02)
        reconnected_after = loop.time() - started

        stopping = loop.time()
        waiting.cancel()
        async with asyncio.timeout(4):
            await asyncio.gather(waiting, return_exceptions=True)
        stopped_after = loop.time() - stopping
    finally:
        waiting.cancel()
        vanish.set()
        server.close()
        await server.wait_closed()
    assert reconnected_after < 2.5  # 0.2 s of silence + at most 1 s for the close + backoff
    assert stopped_after < 2.0
    assert feed.disconnects >= 1


async def test_a_missed_trade_is_recovered_from_the_rest_api():
    fetched = []

    async def fetch_ticker(product_id):
        fetched.append(product_id)
        return {"trade_id": 12, "price": "102.5", "time": "2026-12-14T17:53:01.900000Z"}

    async def script(connection):
        await send(
            connection,
            subscriptions("BTC-USD"),
            ticker("BTC-USD", "100", 10, 500),
            heartbeat("BTC-USD", 12),  # trades 11 and 12 happened; we never got their tickers
            heartbeat("BTC-USD", 12),
        )
        await stay_open(connection)

    async with FakeExchange(script) as exchange:
        feed = make_feed(exchange.url, fetch_ticker=fetch_ticker)
        ticks = await take(feed, 3, real_only=False)
    assert fetched == ["BTC-USD"]
    assert [(t.price, t.is_repeat) for t in ticks] == [(Decimal("100"), False), (Decimal("102.5"), False), (Decimal("102.5"), True)]
    assert (feed.gaps, feed.recovered) == (1, 1)


async def test_an_exchange_that_is_down_is_retried_until_it_is_back():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]

    async def script(connection):
        await send(connection, subscriptions("BTC-USD"), ticker("BTC-USD", "100", 10, 500))
        await stay_open(connection)

    feed = make_feed(f"ws://127.0.0.1:{port}")
    taking = asyncio.create_task(take(feed, 1))
    await asyncio.sleep(0.3)  # nothing listening: connection refused, again and again
    assert feed.disconnects >= 3 and not taking.done()
    async with FakeExchange(script, port=port):
        ticks = await taking
    assert ticks[0].price == Decimal("100")


@pytest.mark.parametrize("bad", ["not json", "[1, 2"])
async def test_a_message_that_is_not_json_reconnects_instead_of_crashing(bad):
    async def broken(connection):
        await connection.send(bad)
        await stay_open(connection)

    async def fine(connection):
        await send(connection, subscriptions("BTC-USD"), ticker("BTC-USD", "100", 10, 500))
        await stay_open(connection)

    async with FakeExchange(broken, fine) as exchange:
        feed = make_feed(exchange.url)
        ticks = await take(feed, 1)
    assert ticks[0].price == Decimal("100") and feed.disconnects == 1
