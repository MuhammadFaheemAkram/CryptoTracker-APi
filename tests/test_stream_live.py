"""
GET /v1/ws for real (Phase 4): a real uvicorn server in this process, real
WebSocket clients ("phones"), the test Redis (database 3), and batches
published the way the ingester's leader publishes them (write_batch).

Every wait has a time limit, so a broken rule fails in seconds instead of
hanging the suite (a lesson from Phase 3's mutation run).
"""

import asyncio
import base64
import json
import os
import signal
import socket
from datetime import timedelta
from decimal import Decimal

import pytest
import uvicorn
import websockets

from app.core.config import settings
from app.main import app, drain_streams_on_exit
from app.market.snapshot import QUOTES_KEY, write_batch
from app.market.state import LiveQuote
from app.stream.hub import get_quote_hub
from tests.conftest import FROZEN_NOW
from tests.test_contract import check_against_fixture

COINS = ["bitcoin", "ethereum", "solana", "tron"]


def quote(coin_id: str, price: str, seconds_old: float = 0, source: str = "coinbase") -> LiveQuote:
    moment = FROZEN_NOW - timedelta(seconds=seconds_old)
    return LiveQuote(coin_id, Decimal(price), 1.25, source, moment, moment)


class Publisher:
    """Writes batches like the ingester's leader: term 1, one seq per batch."""

    def __init__(self, redis):
        self.redis = redis
        self.floor = 1

    async def batch(self, *quotes: LiveQuote, skip: int = 0) -> int:
        self.floor = self.floor + skip
        result = await write_batch(self.redis, term=1, seq_floor=self.floor, now=FROZEN_NOW, quotes=list(quotes))
        self.floor = result.seq + 1
        return result.seq


class StreamServer:
    """uvicorn serving the real app on a free port, inside the test's event loop."""

    async def start(self) -> None:
        config = uvicorn.Config(app, host="127.0.0.1", port=0, log_level="warning", lifespan="on", timeout_graceful_shutdown=2)
        self.server = uvicorn.Server(config)
        self.task = asyncio.create_task(self.server.serve())
        async with asyncio.timeout(5):
            while not self.server.started:
                await asyncio.sleep(0.01)
        self.port = self.server.servers[0].sockets[0].getsockname()[1]
        self.url = f"ws://127.0.0.1:{self.port}/v1/ws"

    async def stop(self) -> None:
        self.server.should_exit = True
        async with asyncio.timeout(10):
            await self.task


class Phone:
    def __init__(self, connection):
        self.connection = connection
        self.received = []

    @classmethod
    async def connect(cls, server: StreamServer) -> "Phone":
        connection = await websockets.connect(server.url, open_timeout=3, close_timeout=1)
        return cls(connection)

    async def send(self, **message) -> None:
        await self.connection.send(json.dumps(message))

    async def recv(self, timeout: float = 3) -> dict:
        async with asyncio.timeout(timeout):
            message = json.loads(await self.connection.recv())
        self.received.append(message)
        return message

    async def expect(self, kind: str, timeout: float = 3) -> dict:
        """The next message of this type (heartbeats skipped unless asked for)."""
        async with asyncio.timeout(timeout):
            while True:
                message = await self.recv(timeout)
                if message["type"] == kind:
                    return message
                if message["type"] != "heartbeat":
                    raise AssertionError(f"expected {kind}, got {message}")

    async def subscribe(self, coins, throttle_ms: int = 1000) -> dict:
        await self.send(type="subscribe", coins=coins, throttleMs=throttle_ms)
        return await self.expect("snapshot")

    async def closed(self, timeout: float = 5) -> tuple[int | None, str | None, list[dict]]:
        """Read until the server closes: (close code, reason, the messages before it)."""
        before = []
        async with asyncio.timeout(timeout):
            try:
                while True:
                    before.append(json.loads(await self.connection.recv()))
            except websockets.ConnectionClosed:
                pass
        return self.connection.close_code, self.connection.close_reason, before

    async def close(self) -> None:
        await self.connection.close()


def prices(message: dict) -> dict[str, str]:
    return {item["coinId"]: item["price"] for item in message["quotes"]}


@pytest.fixture
async def publisher(redis) -> Publisher:
    publisher = Publisher(redis)
    await publisher.batch(*[quote(coin_id, "100") for coin_id in COINS])  # the market before the server starts
    return publisher


@pytest.fixture
async def server(publisher):
    server = StreamServer()
    await server.start()
    yield server
    await server.stop()


@pytest.fixture
def fast(monkeypatch):
    """Paces and timers a test can wait for (the apps' 1 s / 2 s / 5 s stay allowed)."""
    monkeypatch.setattr(settings, "stream_throttle_options_ms", [50, 1000, 2000, 5000])
    monkeypatch.setattr(settings, "stream_heartbeat_seconds", 0.3)


async def test_hello_then_a_snapshot_then_only_what_moved_at_the_phones_pace(server, publisher):
    phone = await Phone.connect(server)
    hello = await phone.expect("hello")
    assert (hello["protocol"], hello["throttleOptionsMs"], hello["heartbeatMs"]) == (1, [1000, 2000, 5000], 15000)
    snapshot = await phone.subscribe(["bitcoin", "solana"], 1000)
    assert prices(snapshot) == {"bitcoin": "100", "solana": "100"}
    loop = asyncio.get_running_loop()
    subscribed_at = loop.time()

    # Three batches in quick succession, one coin the phone doesn't watch.
    await publisher.batch(quote("bitcoin", "101"))
    await publisher.batch(quote("bitcoin", "102"), quote("tron", "7"))
    last = await publisher.batch(quote("bitcoin", "103"), quote("solana", "99"))
    update = await phone.expect("quotes")
    waited = loop.time() - subscribed_at
    assert prices(update) == {"bitcoin": "103", "solana": "99"}  # conflated: only the latest, only its coins
    assert update["seq"] == last
    assert 0.9 <= waited < 1.5  # the snapshot counted as this second's message
    assert update["quotes"][0]["stale"] is False
    await phone.close()


async def test_unsubscribe_pauses_and_a_new_subscribe_starts_with_a_fresh_snapshot(server, publisher, fast):
    phone = await Phone.connect(server)
    await phone.expect("hello")
    await phone.subscribe("all", 50)
    await phone.send(type="unsubscribe")
    await asyncio.sleep(0.1)
    await publisher.batch(quote("bitcoin", "150"))
    message = await phone.recv(timeout=1)
    assert message["type"] == "heartbeat"  # Paused: no quotes, only the "still here"
    snapshot = await phone.subscribe(["bitcoin"], 50)
    assert prices(snapshot) == {"bitcoin": "150"}
    await phone.close()


async def test_ping_pong_and_a_bad_message_is_answered_without_closing(server):
    phone = await Phone.connect(server)
    await phone.expect("hello")
    await phone.send(type="ping", id=7)
    assert await phone.expect("pong") == {"type": "pong", "id": 7}
    await phone.connection.send("not json")
    assert (await phone.expect("error"))["code"] == "invalid_message"
    await phone.send(type="subscribe", coins="all", throttleMs=300)
    assert (await phone.expect("error"))["code"] == "invalid_throttle"
    await phone.send(type="subscribe", coins=["bitcoin", "dogecoin"], throttleMs=1000)
    snapshot = await phone.expect("snapshot")
    error = await phone.expect("error")
    assert prices(snapshot) == {"bitcoin": "100"} and (error["code"], error["coins"]) == ("unknown_coins", ["dogecoin"])
    await phone.connection.send(b"\x00binary")
    assert (await phone.expect("error"))["code"] == "invalid_message"
    await phone.send(type="ping")
    assert await phone.expect("pong") == {"type": "pong"}  # still open after all that
    await phone.close()


async def test_a_quiet_connection_gets_heartbeats_with_the_latest_seq(server, publisher, fast):
    phone = await Phone.connect(server)
    await phone.expect("hello")
    await phone.subscribe(["bitcoin"], 50)
    seq = await publisher.batch(quote("tron", "8"))  # a batch the phone doesn't watch
    heartbeat = await phone.expect("heartbeat", timeout=1)
    assert heartbeat["seq"] in (seq - 1, seq)  # the latest the server knows
    assert heartbeat["serverTime"] == "2026-12-13T12:00:30.000Z"
    assert get_quote_hub().redis_losses == 0  # a quiet market isn't a lost Redis
    await phone.close()


async def test_a_quote_turning_stale_is_pushed_without_any_batch(redis, frozen_clock, fast):
    await Publisher(redis).batch(quote("bitcoin", "100", seconds_old=59), quote("tron", "1", seconds_old=59, source="coingecko"))
    server = StreamServer()
    await server.start()
    try:
        phone = await Phone.connect(server)
        await phone.expect("hello")
        snapshot = await phone.subscribe("all", 50)
        assert [item["stale"] for item in snapshot["quotes"]] == [False, False]
        frozen_clock.set("2026-12-13T12:00:32Z")  # Bitcoin's quote is 61 s old now; Tron's (polled) may be 180
        update = await phone.expect("quotes", timeout=3)
        assert update["quotes"] == [{**snapshot["quotes"][0], "stale": True}]
        await phone.close()
    finally:
        await server.stop()


async def test_a_gap_in_batch_numbers_is_repaired_from_the_snapshot(server, publisher, redis, fast):
    phone = await Phone.connect(server)
    await phone.expect("hello")
    await phone.subscribe("all", 50)
    # A batch the hub never hears about: the hash changes, nothing is published.
    lost = quote("ethereum", "222")
    await redis.hset(QUOTES_KEY, "ethereum", json.dumps({
        "coinId": "ethereum", "price": "222", "change24hPct": lost.change_24h_pct, "source": "coinbase",
        "updatedAt": "2026-12-13T12:00:30.000Z",
    }))
    await publisher.batch(quote("bitcoin", "120"), skip=1)  # the seq jumps by 2: one batch is missing
    seen = {}
    async with asyncio.timeout(3):
        while seen.get("ethereum") != "222" or seen.get("bitcoin") != "120":
            seen.update(prices(await phone.expect("quotes")))
    assert get_quote_hub().gaps == 1
    await phone.close()


async def test_a_redis_blip_keeps_phones_connected_and_catches_them_up(server, publisher, redis, fast):
    phone = await Phone.connect(server)
    await phone.expect("hello")
    await phone.subscribe(["bitcoin"], 50)
    await redis.execute_command("CLIENT", "KILL", "TYPE", "pubsub")  # the hub's subscription dies
    await publisher.batch(quote("bitcoin", "130"))  # published while nobody listens
    update = await phone.expect("quotes", timeout=4)
    assert prices(update) == {"bitcoin": "130"}
    assert get_quote_hub().redis_losses == 1
    await phone.send(type="ping")
    assert (await phone.expect("pong"))["type"] == "pong"  # the same connection all along
    await phone.close()


def raw_websocket(port: int) -> socket.socket:
    """A phone that does the handshake, subscribes, then NEVER reads again (a tiny receive buffer)."""
    raw = socket.socket()
    raw.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
    raw.connect(("127.0.0.1", port))
    key = base64.b64encode(os.urandom(16)).decode()
    raw.sendall(
        f"GET /v1/ws HTTP/1.1\r\nHost: 127.0.0.1\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
        f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n".encode()
    )
    response = b""
    while b"\r\n\r\n" not in response:
        response = response + raw.recv(1)
    assert b" 101 " in response
    payload = json.dumps({"type": "subscribe", "coins": "all", "throttleMs": 50}).encode()
    mask = os.urandom(4)
    masked = bytes(byte ^ mask[index % 4] for index, byte in enumerate(payload))
    raw.sendall(bytes([0x81, 0x80 | len(payload)]) + mask + masked)  # a client's frame must be masked
    return raw


async def test_a_slow_consumer_is_closed_and_never_slows_the_others(redis, monkeypatch, fast):
    monkeypatch.setattr(settings, "stream_send_timeout_seconds", 0.5)
    coins = [f"coin-{number}" for number in range(40)]
    publisher = Publisher(redis)
    await publisher.batch(*[quote(coin_id, "1") for coin_id in coins])
    server = StreamServer()
    await server.start()
    hub = get_quote_hub()
    try:
        healthy = await Phone.connect(server)
        await healthy.expect("hello")
        await healthy.subscribe("all", 50)
        slow = await asyncio.to_thread(raw_websocket, server.port)

        async def keep_publishing():
            step = 0
            while True:
                step = step + 1
                await publisher.batch(*[quote(coin_id, f"1.{step:04d}") for coin_id in coins])
                await asyncio.sleep(0.01)

        publishing = asyncio.create_task(keep_publishing())
        loop = asyncio.get_running_loop()
        longest_gap = 0.0
        last = loop.time()
        try:
            async with asyncio.timeout(20):
                while hub.count > 1:
                    await healthy.expect("quotes", timeout=2)
                    longest_gap = max(longest_gap, loop.time() - last)
                    last = loop.time()
            for _ in range(10):  # and the healthy phone keeps getting its updates after
                await healthy.expect("quotes", timeout=2)
        finally:
            publishing.cancel()
            slow.close()
        assert hub.count == 1
        assert longest_gap < 0.5  # never held up by the slow one (its pace is 50 ms)
        await healthy.close()
    finally:
        await server.stop()


async def test_limits_per_ip_message_size_and_message_rate(server, monkeypatch):
    monkeypatch.setattr(settings, "stream_max_connections_per_ip", 2)
    monkeypatch.setattr(settings, "stream_messages_burst", 3)
    monkeypatch.setattr(settings, "stream_messages_per_second", 0.1)
    first, second = await Phone.connect(server), await Phone.connect(server)
    third = await Phone.connect(server)
    code, reason, before = await third.closed()
    assert (code, reason, before[-1]) == (1008, "too_many_connections", {"type": "closing", "reason": "too_many_connections", "retryMs": None})

    await first.expect("hello")
    await first.connection.send(json.dumps({"type": "ping", "pad": "x" * settings.stream_max_message_bytes}))
    assert (await first.closed())[:2] == (1009, "message_too_big")

    await second.expect("hello")
    for _ in range(4):
        await second.send(type="ping")
    assert (await second.closed())[:2] == (1008, "too_many_messages")


async def test_a_full_process_and_a_process_without_the_market_say_when_to_come_back(server, monkeypatch, redis_down):
    monkeypatch.setattr(settings, "stream_max_connections", 1)
    first = await Phone.connect(server)
    await first.expect("hello")
    code, reason, before = await (await Phone.connect(server)).closed()
    assert (code, reason) == (1013, "server_full")
    assert settings.stream_reconnect_min_ms <= before[-1]["retryMs"] <= settings.stream_reconnect_max_ms
    await first.close()

    # A process that never got the market from Redis (Redis is down for this one).
    import app.stream.session as session_module

    monkeypatch.setattr(session_module, "MARKET_WAIT_SECONDS", 0.2)
    get_quote_hub().loaded = False
    await get_quote_hub().close()
    code, reason, _ = await (await Phone.connect(server)).closed()
    assert (code, reason) == (1013, "market_unavailable")


async def test_the_drain_spreads_the_phones_and_refuses_new_ones(server):
    phones = [await Phone.connect(server) for _ in range(5)]
    for phone in phones:
        await phone.expect("hello")
        await phone.subscribe(["bitcoin"])
    get_quote_hub().drain("server_restart")
    delays = []
    for phone in phones:
        code, reason, before = await phone.closed()
        assert (code, reason, before[-1]["type"]) == (1012, "server_restart", "closing")
        delays.append(before[-1]["retryMs"])
    assert all(1000 <= delay <= 10_000 for delay in delays) and len(set(delays)) > 1
    code, reason, _ = await (await Phone.connect(server)).closed()
    assert (code, reason) == (1012, "server_restart")
    assert get_quote_hub().count == 0


async def test_a_connection_is_asked_to_reconnect_after_its_lifetime(server, monkeypatch):
    monkeypatch.setattr(settings, "stream_max_seconds", 0.5)
    phone = await Phone.connect(server)
    code, reason, before = await phone.closed(timeout=3)
    assert (code, reason) == (4000, "max_age")
    assert 0 <= before[-1]["retryMs"] <= 1000


async def test_sigterm_drains_the_streams_first_and_only_then_calls_uvicorns_handler():
    calls = []
    previous = signal.signal(signal.SIGUSR1, lambda signum, frame: calls.append("uvicorn"))

    async def drained(seconds: float) -> None:
        calls.append("drained")

    try:
        drain_streams_on_exit(signals=(signal.SIGUSR1,), drain=lambda: calls.append("drain"), drained=drained)
        os.kill(os.getpid(), signal.SIGUSR1)
        async with asyncio.timeout(2):
            while len(calls) < 3:
                await asyncio.sleep(0.01)
        # uvicorn would close every WebSocket itself: it must hear of the
        # signal only after every phone got its "closing".
        assert calls == ["drain", "drained", "uvicorn"]
        os.kill(os.getpid(), signal.SIGUSR1)  # a second signal goes to uvicorn at once
        async with asyncio.timeout(2):
            while len(calls) < 4:
                await asyncio.sleep(0.01)
        assert calls == ["drain", "drained", "uvicorn", "uvicorn"]
    finally:
        signal.signal(signal.SIGUSR1, previous)


async def test_a_phone_that_follows_the_protocol_ends_with_exactly_the_servers_market(server, publisher, redis, fast):
    """
    Batches every few milliseconds while the phone subscribes again and again.
    A phone that replaces its state on "snapshot" and applies "quotes" must end
    with exactly Redis's market: nothing lost between a snapshot and the
    updates, nothing applied twice, seq never going back.
    """
    phone = await Phone.connect(server)
    await phone.expect("hello")
    state: dict[str, str] = {}
    last_seq = 0

    def apply(message: dict) -> None:
        nonlocal last_seq
        if message["type"] == "snapshot":
            state.clear()
        if message["type"] in ("snapshot", "quotes"):
            assert message["seq"] >= last_seq
            last_seq = message["seq"]
            state.update(prices(message))

    async def storm():
        for step in range(150):
            coin_id = COINS[step % len(COINS)]
            await publisher.batch(quote(coin_id, f"{100 + step}"))
            await asyncio.sleep(0.002)

    storming = asyncio.create_task(storm())
    for _ in range(6):
        await phone.send(type="subscribe", coins="all", throttleMs=50)
        await asyncio.sleep(0.03)
    async with asyncio.timeout(10):
        while not storming.done():
            apply(await phone.recv())
    expected = {}
    for coin_id, text in (await redis.hgetall(QUOTES_KEY)).items():
        expected[coin_id] = json.loads(text)["price"]
    # The last updates arrive at the phone's pace (heartbeats keep coming, so
    # "wait until quiet" never ends): read until the state matches, or fail.
    async with asyncio.timeout(3):
        while state != expected:
            apply(await phone.recv())
    assert state == expected
    await phone.close()


async def test_every_stream_message_is_exactly_its_v1_fixture(server, publisher, fast):
    """The messages the apps will decode in 7A, from a real session (docs/STREAM_PROTOCOL.md)."""
    phone = await Phone.connect(server)
    hello = await phone.expect("hello")
    check_against_fixture("stream_hello_v1.json", {**hello, "throttleOptionsMs": [1000, 2000, 5000], "heartbeatMs": 15000})
    check_against_fixture("stream_snapshot_v1.json", await phone.subscribe(["bitcoin", "ethereum"], 1000))
    await publisher.batch(quote("bitcoin", "67301.42"))
    check_against_fixture("stream_quotes_v1.json", await phone.expect("quotes"))
    check_against_fixture("stream_heartbeat_v1.json", await phone.expect("heartbeat", timeout=2))
    await phone.send(type="subscribe", coins=["bitcoin", "dogecoin"], throttleMs=1000)
    await phone.expect("snapshot")
    check_against_fixture("stream_error_v1.json", await phone.expect("error"))
    await phone.send(type="ping", id="p1")
    check_against_fixture("stream_pong_v1.json", await phone.expect("pong"))
    get_quote_hub().drain("server_restart")
    _, _, before = await phone.closed()
    check_against_fixture("stream_closing_v1.json", {**before[-1], "retryMs": 4321})
