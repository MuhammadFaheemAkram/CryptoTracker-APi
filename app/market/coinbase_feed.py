"""
COINBASE'S LIVE PRICES (Phase 3): the public WebSocket feed, as a MarketFeed.

    wss://ws-feed.exchange.coinbase.com     no account, no key

    we send     {"type": "subscribe", "product_ids": ["BTC-USD", ...],
                 "channels": ["ticker", "heartbeat"]}
    it sends    subscriptions   what we're subscribed to (a delisted product is
                                refused with an "error" message, the rest work)
                ticker          a TRADE: price, open_24h, time, trade_id, and a
                                per-product sequence number
                heartbeat       every second, per product: "the last trade is
                                still trade_id N"

Measured on 2026-12-14 (26 products, 30 s): about 23 tickers and 25
heartbeats a second; Bitcoin 14 trades a second, Shiba Inu 1 in 30 s. A
trade reaches us ~105 ms after its exchange time (p50; p99 ~320 ms).

THE FIRST TICKER IS OLD
Right after subscribing, Coinbase sends one ticker per product: its LAST
trade, which for a quiet coin can be a minute old. That's correct (it is
the last price) and its time says so.

HEARTBEATS KEEP A QUIET COIN HONEST
A coin with one trade a minute isn't stale, nobody traded it. Every
heartbeat whose last_trade_id is the trade we already have becomes a
REPEAT tick (Tick.is_repeat): "this price still stands, as of now". The
market state then keeps the quote fresh without moving it (app/market/state.py).

GAPS: A TRADE WE NEVER SAW
A heartbeat that names a NEWER trade than the last ticker we got means a
ticker message was lost (Coinbase documents that it can drop messages). We
then ask the REST API for that product's last trade (fetch_ticker), at most
once per product every 30 s. That costs the stream one HTTP round trip
(~150 ms), and gaps are rare (none in our 30 s recording), so the simple
inline call wins over a second task.

OUT OF ORDER
Ticker sequence numbers increase per product; they jump by a lot between two
tickers, because they count every order-book event, not just trades. So a
jump is NOT a gap (the heartbeat tells us that). A sequence number at or
below the last one IS a duplicate or a late message: dropped.

THE CONNECTION
  - subscribe at once (Coinbase closes a connection that hasn't subscribed
    within 5 s);
  - a WATCHDOG: nothing at all for `silence_seconds` (heartbeats come every
    second) -> the connection is dead even if TCP hasn't noticed: close it;
  - reconnect with exponential backoff and FULL JITTER: wait a random time
    between 0 and min(max, min * 2^attempt). The attempt count resets once a
    connection has stayed up for 10 s, so a flapping server can't make us
    hammer it;
  - every reconnect subscribes again and starts with the snapshot tickers,
    so nothing needs to be "caught up" by hand.
"""

import asyncio
import json
import logging
import random
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import datetime
from decimal import Decimal, InvalidOperation

import websockets
from websockets.exceptions import WebSocketException

from app.core import clock
from app.market.freshness import SOURCE_COINBASE
from app.market.ticks import Tick

logger = logging.getLogger(__name__)

# A connection that lived this long was healthy: the backoff starts over.
HEALTHY_SECONDS = 10.0
# A product's missed trade is fetched from REST at most this often.
REFETCH_EVERY_SECONDS = 30.0
REFETCH_TIMEOUT_SECONDS = 3.0
OPEN_TIMEOUT_SECONDS = 10.0
# How long closing waits for the exchange to answer our close frame. The
# library's default is 10 s, and a DEAD peer (the reason the watchdog closes
# a connection) never answers: found in the live check, it added 10 s to
# every reconnect and every shutdown. A live peer answers in milliseconds.
CLOSE_TIMEOUT_SECONDS = 1.0
MAX_MESSAGE_BYTES = 1 << 20

FetchTicker = Callable[[str], Awaitable[dict]]


class SilentConnection(Exception):
    """The watchdog fired: nothing arrived for `silence_seconds`."""


def backoff_seconds(attempt: int, minimum: float, maximum: float, rng: random.Random) -> float:
    """Full jitter: uniform in [0, min(maximum, minimum * 2^attempt)]."""
    ceiling = min(maximum, minimum * (2 ** min(attempt, 30)))
    return rng.uniform(0, ceiling)


def parse_time(text: str) -> datetime:
    """Coinbase's "2026-12-14T17:53:01.014462Z" -> an aware datetime (UTC)."""
    return datetime.fromisoformat(text)


def parse_price(text: object) -> Decimal | None:
    """Coinbase sends prices as TEXT ("1441.77"): exact, straight to Decimal."""
    if not isinstance(text, str):
        return None
    try:
        value = Decimal(text)
    except InvalidOperation:
        return None
    if not value.is_finite():
        return None
    return value


class ProductState:
    """What the feed remembers about one product, between messages."""

    __slots__ = ("sequence", "trade_id", "price", "open_24h", "refetched_at")

    def __init__(self):
        self.sequence = 0
        self.trade_id: int | None = None
        self.price: Decimal | None = None
        self.open_24h: Decimal | None = None
        self.refetched_at = float("-inf")


class CoinbaseFeed:
    name = "coinbase"

    def __init__(
        self,
        products: dict[str, str],
        url: str,
        silence_seconds: float = 5.0,
        reconnect_min_seconds: float = 0.5,
        reconnect_max_seconds: float = 30.0,
        fetch_ticker: FetchTicker | None = None,
        ssl_context=None,
        rng: random.Random | None = None,
    ):
        """`products`: Coinbase product id -> our coin id ({"BTC-USD": "bitcoin"})."""
        self.products = dict(products)
        self.url = url
        self.silence_seconds = silence_seconds
        self.reconnect_min_seconds = reconnect_min_seconds
        self.reconnect_max_seconds = reconnect_max_seconds
        self.fetch_ticker = fetch_ticker
        self.ssl_context = ssl_context
        self.rng = rng or random.Random()
        self.state: dict[str, ProductState] = {}
        for product_id in self.products:
            self.state[product_id] = ProductState()
        self._to_refetch: list[str] = []
        # Counters (the leader logs them; the tests read them).
        self.connects = 0
        self.disconnects = 0
        self.messages = 0
        self.tickers = 0
        self.heartbeats = 0
        self.repeats = 0
        self.out_of_order = 0
        self.gaps = 0
        self.recovered = 0
        self.refused: set[str] = set()

    # --- The connection loop ----------------------------------------------------

    def subscribe_message(self) -> str:
        return json.dumps(
            {"type": "subscribe", "product_ids": sorted(self.products), "channels": ["ticker", "heartbeat"]}
        )

    async def ticks(self) -> AsyncIterator[Tick]:
        attempt = 0
        while True:
            connected_at = None
            try:
                async with websockets.connect(
                    self.url,
                    ssl=self.ssl_context,
                    open_timeout=OPEN_TIMEOUT_SECONDS,
                    close_timeout=CLOSE_TIMEOUT_SECONDS,
                    max_size=MAX_MESSAGE_BYTES,
                ) as connection:
                    connected_at = time.monotonic()
                    self.connects = self.connects + 1
                    await connection.send(self.subscribe_message())
                    while True:
                        try:
                            raw = await asyncio.wait_for(connection.recv(), timeout=self.silence_seconds)
                        except TimeoutError:
                            raise SilentConnection(f"nothing for {self.silence_seconds:g} s") from None
                        self.messages = self.messages + 1
                        for tick in self.handle(json.loads(raw), clock.utc_now()):
                            yield tick
                        while len(self._to_refetch) > 0:
                            tick = await self._refetch(self._to_refetch.pop())
                            if tick is not None:
                                yield tick
                        if attempt > 0 and time.monotonic() - connected_at >= HEALTHY_SECONDS:
                            attempt = 0
            except (OSError, TimeoutError, WebSocketException, SilentConnection, ValueError) as error:
                # ValueError: a message that isn't JSON. Anything else is a bug
                # and is NOT caught: it should crash loudly, not loop quietly.
                self.disconnects = self.disconnects + 1
                if connected_at is not None and time.monotonic() - connected_at >= HEALTHY_SECONDS:
                    attempt = 0
                delay = backoff_seconds(attempt, self.reconnect_min_seconds, self.reconnect_max_seconds, self.rng)
                logger.warning(
                    "Coinbase feed disconnected (%s: %s); reconnecting in %.2f s (attempt %s).",
                    type(error).__name__, str(error)[:120], delay, attempt + 1,
                )
                attempt = attempt + 1
                await asyncio.sleep(delay)

    # --- One message -> ticks (pure apart from the per-product memory) ------------

    def handle(self, message: dict, received_at: datetime) -> list[Tick]:
        kind = message.get("type")
        if kind == "ticker":
            return self._on_ticker(message)
        if kind == "heartbeat":
            return self._on_heartbeat(message)
        if kind == "subscriptions":
            self._on_subscriptions(message)
        elif kind == "error":
            logger.warning("Coinbase refused part of the subscription: %s", message.get("reason") or message.get("message"))
        # Anything else: Coinbase says clients must ignore types they don't know.
        return []

    def _on_subscriptions(self, message: dict) -> None:
        subscribed = set()
        for channel in message.get("channels") or []:
            if channel.get("name") == "ticker":
                for product_id in channel.get("product_ids") or []:
                    subscribed.add(product_id)
        self.refused = set(self.products) - subscribed
        logger.info(
            "Coinbase: subscribed to %s of %s products%s.",
            len(subscribed & set(self.products)), len(self.products),
            f" (refused: {', '.join(sorted(self.refused))})" if self.refused else "",
        )

    def _on_ticker(self, message: dict) -> list[Tick]:
        product_id = message.get("product_id")
        state = self.state.get(product_id)
        price = parse_price(message.get("price"))
        if state is None or price is None or "time" not in message:
            return []
        sequence = message.get("sequence")
        if isinstance(sequence, int):
            if sequence <= state.sequence:
                self.out_of_order = self.out_of_order + 1
                return []
            state.sequence = sequence
        self.tickers = self.tickers + 1
        trade_id = message.get("trade_id")
        if isinstance(trade_id, int):
            state.trade_id = trade_id
        state.price = price
        state.open_24h = parse_price(message.get("open_24h"))
        size = parse_price(message.get("last_size"))  # Phase 5: the candle's volume
        return [Tick(self.products[product_id], price, parse_time(message["time"]), SOURCE_COINBASE, state.open_24h, size=size)]

    def _on_heartbeat(self, message: dict) -> list[Tick]:
        self.heartbeats = self.heartbeats + 1
        product_id = message.get("product_id")
        state = self.state.get(product_id)
        last_trade_id = message.get("last_trade_id")
        if state is None or state.price is None or state.trade_id is None or not isinstance(last_trade_id, int):
            return []  # no ticker yet: nothing to confirm
        if last_trade_id == state.trade_id:
            self.repeats = self.repeats + 1
            return [
                Tick(
                    self.products[product_id], state.price, parse_time(message["time"]),
                    SOURCE_COINBASE, state.open_24h, is_repeat=True,
                )
            ]
        if last_trade_id > state.trade_id:
            # A trade happened that no ticker told us about: a lost message.
            self.gaps = self.gaps + 1
            if self.fetch_ticker is not None and time.monotonic() - state.refetched_at >= REFETCH_EVERY_SECONDS:
                state.refetched_at = time.monotonic()
                self._to_refetch.append(product_id)
        # last_trade_id < ours: the heartbeat was sent before our latest ticker.
        return []

    async def _refetch(self, product_id: str) -> Tick | None:
        """The missed trade, from REST. None when it fails (the next ticker will fix it)."""
        state = self.state[product_id]
        try:
            body = await asyncio.wait_for(self.fetch_ticker(product_id), timeout=REFETCH_TIMEOUT_SECONDS)
        except Exception as error:  # noqa: BLE001 - any failure: skip, never crash the feed
            logger.warning("Could not fetch %s's missed trade (%s).", product_id, type(error).__name__)
            return None
        price = parse_price(body.get("price"))
        trade_id = body.get("trade_id")
        if price is None or not isinstance(trade_id, int) or "time" not in body:
            return None
        if state.trade_id is not None and trade_id <= state.trade_id:
            return None  # a ticker got there first
        state.trade_id = trade_id
        state.price = price
        self.recovered = self.recovered + 1
        return Tick(self.products[product_id], price, parse_time(body["time"]), SOURCE_COINBASE, state.open_24h)

    def summary(self) -> str:
        return (
            f"coinbase: {self.connects} connects, {self.tickers} trades, {self.repeats} repeats, "
            f"{self.gaps} gaps ({self.recovered} recovered), {self.out_of_order} out of order"
        )
