"""
THE QUOTE HUB (Phase 4): ONE Redis subscription per API process, the whole
market in memory, fanned out to every phone connected to this process.

    ingester leader ── every 250 ms ──> PUBLISH ct:market:batches {"seq": 1042, "quotes": [...]}
                                               │  Redis pub/sub: every API process gets it
                                               ▼
            QuoteHub (ONE per process): its own copy of the market (seq + latest quote per coin)
                                               │  only to phones watching a coin that moved
                                               ▼
            each phone's Listener: "bitcoin and solana changed" ──> its sender, at its own pace

The pattern is FlagKit's RevisionHub, with four differences:

1. THE HUB KEEPS THE WHOLE MARKET, not just "something changed". When it
   connects it subscribes FIRST, waits for Redis to confirm, THEN reads the
   snapshot: every batch after the snapshot's seq is new, every one before
   is already in it, so nothing falls between the two. After that it applies
   every batch. A phone's subscribe is then answered FROM MEMORY in one
   synchronous step (subscribe()): the phone joins the listeners and gets
   the snapshot with no `await` in between, so no batch can slip through
   the gap. Bonus: 2,000 phones reconnecting after a deploy cost ZERO Redis
   reads. (Android analogy: a StateFlow. A new collector gets the current
   value first, then every change.)

2. A LISTENER KEEPS ONLY WHICH COINS CHANGED, not a queue of quotes. The
   latest price is always the hub's, so a phone on a slow network can't make
   memory grow: Bitcoin moving 40 times while it was busy is ONE "bitcoin
   changed", sent with Bitcoin's price at that moment. That's conflation,
   per phone, at the pace the phone asked for (1 s / 2 s / 5 s).

3. A REDIS BLIP COSTS A PAUSE, NOT A RECONNECT STORM. FlagKit closed every
   stream when Redis went away. Here the phones stay connected (the market
   in memory is still right, just not moving), the hub reconnects (1 s, 2 s,
   4 s… at most 10 s), reads the snapshot again and sends each phone only
   the coins that changed meanwhile. A gap in the batch numbers (a message
   lost in a network hiccup) is repaired the same way.

4. "STALE" IS PUSHED. A quote turns stale with time alone (60 s without
   news; app/market/freshness.py), with no batch to say so. The hub keeps
   each quote's "turns stale at" moment and, when it passes, tells the
   phones watching that coin, so a phone shows "old" without polling.

5. ALERTS (Phase 7B). The same subscription also listens to ct:alerts:fired,
   where the ingester publishes each notification right after committing
   it. The hub keeps the signed-in phones by person (`auth` on the stream)
   and puts {"type": "alert"} in each of that person's outboxes: never
   throttled, never conflated (an alert isn't a price; every one counts).
   A lost message costs nothing durable: the notification is in the list,
   and the push goes out anyway (app/services/push_delivery.py).
"""

import asyncio
import heapq
import json
import logging
import random
import uuid
from collections import Counter, deque
from datetime import datetime, timedelta

from redis.asyncio.client import PubSub
from redis.exceptions import RedisError

from app.core import clock
from app.core.config import settings
from app.core.metrics import HUB_BATCH_AGE, counter, gauge, register_reader, unregister_reader
from app.core.redis_client import ALERTS_CHANNEL, get_redis
from app.market.freshness import stale_after_seconds
from app.market.snapshot import BATCH_CHANNEL, Snapshot, read_snapshot
from app.stream.protocol import alert_message, quote_fragment

logger = logging.getLogger(__name__)

# How often the hub checks for quotes that just turned stale.
STALE_CHECK_SECONDS = 1.0


def reconnect_delay_ms() -> int:
    """A random reconnect delay: spreads a crowd told "reconnect" at the same instant."""
    return random.randint(settings.stream_reconnect_min_ms, settings.stream_reconnect_max_ms)


def turns_stale_at(entry: dict) -> datetime:
    return datetime.fromisoformat(entry["updatedAt"]) + timedelta(seconds=stale_after_seconds(entry["source"]))


class Listener:
    """
    One phone. Only the hub changes `changed_coins` and only the phone's own
    sender task reads it, both on the one event loop, so no lock is needed.
    """

    def __init__(self, ip: str):
        self.ip = ip
        self.subscribed = False
        self.coins: frozenset[str] | None = frozenset()  # None = all
        self.throttle_ms = 0
        self.changed_coins: set[str] = set()  # moved since the last send
        self.outbox: deque[str] = deque()  # snapshot, pong, error: sent first, never throttled
        self.wake = asyncio.Event()
        self.closed_reason: str | None = None
        self.retry_ms: int | None = None
        # Phase 7B: who signed in on this connection, and until when (the
        # event loop's clock: the moment the token expires).
        self.user_id: uuid.UUID | None = None
        self.auth_deadline: float | None = None

    def mark(self, coin_id: str) -> None:
        self.changed_coins.add(coin_id)
        self.wake.set()

    def push(self, text: str) -> None:
        self.outbox.append(text)
        self.wake.set()

    def close(self, reason: str, retry_ms: int | None = None) -> None:
        if self.closed_reason is None:
            self.closed_reason = reason
            self.retry_ms = retry_ms
        self.wake.set()


class QuoteHub:
    def __init__(self):
        # The market, as this process knows it.
        self.seq: int | None = None
        self.entries: dict[str, dict] = {}  # coin id -> the snapshot's quote JSON (parsed)
        self.loaded = False  # the market has been read from Redis at least once
        # Ready-made JSON per coin: (updatedAt, price, stale) -> text. Built once, sent to every phone.
        self._fragments: dict[str, tuple[tuple, str]] = {}
        self._stale_queue: list[tuple[datetime, str, str]] = []  # (when, coin id, the updatedAt it was for)
        # Who listens to what.
        self.listeners: set[Listener] = set()
        self._by_coin: dict[str, set[Listener]] = {}
        self._all: set[Listener] = set()
        self._per_ip: Counter[str] = Counter()
        self._by_user: dict[uuid.UUID, set[Listener]] = {}  # Phase 7B: signed-in phones
        # Running.
        self._live = asyncio.Event()
        self._supervisor: asyncio.Task | None = None
        self._pubsub: PubSub | None = None
        self._resync_needed = False
        self.draining = False
        # Counters (logged; Phase 8 turns them into metrics).
        self.batches = 0
        self.gaps = 0
        self.resyncs = 0
        self.redis_losses = 0
        self.stale_pushes = 0
        self.alerts_relayed = 0

    # ------------------------------------------------------------------ listeners

    @property
    def count(self) -> int:
        return len(self.listeners)

    def count_for_ip(self, ip: str) -> int:
        return self._per_ip[ip]

    @property
    def is_live(self) -> bool:
        return self._live.is_set()

    def add(self, listener: Listener) -> None:
        # Synchronous on purpose: the caller checks the limits and adds with
        # no `await` in between, so two phones can't both take the last place.
        self.listeners.add(listener)
        self._per_ip[listener.ip] += 1

    def remove(self, listener: Listener) -> None:
        if listener not in self.listeners:
            return
        self.sign_out(listener)
        self._unindex(listener)
        self.listeners.discard(listener)
        self._per_ip[listener.ip] -= 1
        if self._per_ip[listener.ip] <= 0:
            del self._per_ip[listener.ip]

    def _unindex(self, listener: Listener) -> None:
        self._all.discard(listener)
        if listener.coins:
            for coin_id in listener.coins:
                watchers = self._by_coin.get(coin_id)
                if watchers is not None:
                    watchers.discard(listener)
                    if not watchers:
                        del self._by_coin[coin_id]

    def subscribe(self, listener: Listener, coins: frozenset[str] | None, throttle_ms: int) -> tuple[int | None, list[str], list[str]]:
        """
        Start (or replace) what a phone watches. Returns (seq, the snapshot's
        quote fragments, unknown coin ids). SYNCHRONOUS: the phone joins the
        listeners and gets the state as of `seq` in one step, so every batch
        after `seq` reaches it and every batch before is already in the snapshot.
        """
        self._unindex(listener)
        unknown = []
        if coins is None:
            wanted = sorted(self.entries)
            self._all.add(listener)
            listener.coins = None
        else:
            known = set()
            for coin_id in coins:
                if coin_id in self.entries:
                    known.add(coin_id)
                else:
                    unknown.append(coin_id)
            listener.coins = frozenset(known)
            for coin_id in known:
                self._by_coin.setdefault(coin_id, set()).add(listener)
            wanted = sorted(known)
        listener.subscribed = True
        listener.throttle_ms = throttle_ms
        listener.changed_coins.clear()  # the snapshot replaces whatever was waiting
        now = clock.utc_now()
        fragments = []
        for coin_id in wanted:
            fragments.append(self.fragment(coin_id, now))
        return self.seq, fragments, sorted(unknown)

    # ------------------------------------------------------------------ signed-in phones (Phase 7B)

    def sign_in(self, listener: Listener, user_id: uuid.UUID, deadline: float) -> None:
        """This connection is `user_id`'s until `deadline` (loop time). Replaces whoever it was."""
        self.sign_out(listener)
        listener.user_id = user_id
        listener.auth_deadline = deadline
        self._by_user.setdefault(user_id, set()).add(listener)

    def sign_out(self, listener: Listener) -> None:
        user_id = listener.user_id
        listener.user_id = None
        listener.auth_deadline = None
        if user_id is None:
            return
        phones = self._by_user.get(user_id)
        if phones is not None:
            phones.discard(listener)
            if not phones:
                del self._by_user[user_id]

    def signed_in(self, user_id: uuid.UUID) -> int:
        return len(self._by_user.get(user_id, ()))

    def handle_alerts(self, data: dict) -> int:
        """
        One message from ct:alerts:fired -> each notification to its owner's
        signed-in phones (the JSON text made once, sent to all of them).
        Returns how many messages were queued.
        """
        items = data.get("notifications")
        if not isinstance(items, list):
            logger.warning("Quote hub: ignored a malformed alerts message")
            return 0
        queued = 0
        for item in items:
            if not isinstance(item, dict):
                continue
            try:
                user_id = uuid.UUID(str(item.get("userId")))
            except ValueError:
                continue
            phones = self._by_user.get(user_id)
            notification = item.get("notification")
            if not phones or not isinstance(notification, dict):
                continue
            text = alert_message(json.dumps(notification, separators=(",", ":"), ensure_ascii=False))
            for listener in phones:
                listener.push(text)
                queued = queued + 1
        self.alerts_relayed = self.alerts_relayed + queued
        return queued

    def unsubscribe(self, listener: Listener) -> None:
        self._unindex(listener)
        listener.subscribed = False
        listener.coins = frozenset()
        listener.changed_coins.clear()

    def fragment(self, coin_id: str, now: datetime) -> str:
        """The coin's quote as JSON text, `stale` as of `now`. Cached: built once for every phone."""
        entry = self.entries[coin_id]
        stale = now > turns_stale_at(entry)
        key = (entry["updatedAt"], entry["price"], entry["source"], entry["change24hPct"], stale)
        cached = self._fragments.get(coin_id)
        if cached is not None and cached[0] == key:
            return cached[1]
        text = quote_fragment(entry, stale)
        self._fragments[coin_id] = (key, text)
        return text

    def _notify(self, coin_id: str) -> None:
        for listener in self._by_coin.get(coin_id, ()):
            listener.mark(coin_id)
        for listener in self._all:
            listener.mark(coin_id)

    def drain(self, reason: str) -> None:
        """Shutdown: every phone is told to reconnect (each after its own random delay); new ones are refused."""
        if self.draining:
            return
        self.draining = True
        logger.info("Draining %d stream(s) before shutdown", self.count)
        for listener in list(self.listeners):
            listener.close(reason, reconnect_delay_ms())

    async def wait_empty(self, seconds: float) -> None:
        """After drain(): until every phone got its goodbye and left (or `seconds` passed)."""
        try:
            async with asyncio.timeout(seconds):
                while self.listeners:
                    await asyncio.sleep(0.02)
        except TimeoutError:
            logger.warning("Drain: %d stream(s) still open after %.1f s", self.count, seconds)

    # ------------------------------------------------------------------ the market

    def apply(self, seq: int | None, entries: list[dict]) -> int:
        """Batch quotes -> the market; phones watching a coin that moved are told. Returns how many moved."""
        moved = 0
        for entry in entries:
            coin_id = entry.get("coinId")
            if not isinstance(coin_id, str):
                continue
            if self.entries.get(coin_id) == entry:
                continue  # a resync re-reading what we already have
            self.entries[coin_id] = entry
            heapq.heappush(self._stale_queue, (turns_stale_at(entry), coin_id, entry["updatedAt"]))
            self._notify(coin_id)
            moved = moved + 1
        if seq is not None and (self.seq is None or seq > self.seq):
            self.seq = seq
        return moved

    def read_metrics(self):
        """Phase 8: this replica's stream, read at scrape time (app/core/metrics.py)."""
        yield gauge("ct_stream_connections", "Open sockets on this API replica.", len(self.listeners))
        yield gauge("ct_stream_signed_in_people", "People with at least one signed-in socket here (Phase 7B).", len(self._by_user))
        yield gauge("ct_hub_seq", "The last batch this hub applied.", self.seq or 0)
        yield counter(
            "ct_hub_events", "The hub: batches applied, gaps found, resyncs, Redis losses, stale prices pushed, alerts relayed.",
            {
                "batches": self.batches, "gaps": self.gaps, "resyncs": self.resyncs, "redis_losses": self.redis_losses,
                "stale_pushes": self.stale_pushes, "alerts_relayed": self.alerts_relayed,
            },
            "event",
        )

    def handle_batch(self, data: dict) -> None:
        """One message from the channel. Old or repeated: ignored. A gap: applied, then a resync."""
        seq = data.get("seq")
        quotes = data.get("quotes")
        if isinstance(seq, bool) or not isinstance(seq, int) or not isinstance(quotes, list):
            logger.warning("Quote hub: ignored a malformed batch")
            return
        if self.seq is not None and seq <= self.seq:
            return  # already in our market (sent before the snapshot we read)
        if self.seq is not None and seq != self.seq + 1:
            # Batches are numbered one by one: a jump means we lost some. What
            # they changed is in the snapshot; read it after this batch.
            self.gaps = self.gaps + 1
            self._resync_needed = True
        self.batches = self.batches + 1
        observe_batch_age(quotes)
        self.apply(seq, quotes)

    def load(self, snapshot: Snapshot | None) -> int:
        """A snapshot from Redis -> only the coins that differ reach the phones."""
        self.loaded = True
        if snapshot is None:
            return 0  # no leader has written yet: phones get an empty market and wait
        self.resyncs = self.resyncs + 1
        return self.apply(snapshot.seq, list(snapshot.quotes.values()))

    def check_stale(self, now: datetime) -> int:
        """Quotes whose "turns stale at" has passed: their phones are told. Returns how many."""
        pushed = 0
        while self._stale_queue and self._stale_queue[0][0] < now:
            _, coin_id, updated_at = heapq.heappop(self._stale_queue)
            entry = self.entries.get(coin_id)
            if entry is None or entry["updatedAt"] != updated_at:
                continue  # a newer quote arrived since: that one has its own moment
            self._notify(coin_id)
            pushed = pushed + 1
        self.stale_pushes = self.stale_pushes + pushed
        return pushed

    # ------------------------------------------------------------------ running

    def ensure_started(self) -> None:
        if self._supervisor is None or self._supervisor.done():
            self._supervisor = asyncio.get_running_loop().create_task(self._supervise(), name="quote-hub")

    async def wait_loaded(self, seconds: float) -> bool:
        """True once the market was read from Redis at least once (it may be older now, never wrong)."""
        self.ensure_started()
        if self.loaded:
            return True
        try:
            async with asyncio.timeout(seconds):
                await self._live.wait()
        except TimeoutError:
            return False
        return True

    async def _supervise(self) -> None:
        backoff = 1.0
        while True:
            try:
                await self._connect()
                backoff = 1.0  # it worked: the next outage starts again at 1 s
                await self._read()
            except asyncio.CancelledError:
                raise
            except Exception as error:  # Redis gone, or anything unexpected: same answer
                if self._live.is_set():
                    self.redis_losses = self.redis_losses + 1
                    logger.warning(
                        "Quote hub lost Redis (%s); %d stream(s) keep the last market and wait",
                        type(error).__name__, self.count,
                    )
                self._live.clear()
                await self._drop_pubsub()
                await asyncio.sleep(backoff * random.uniform(0.5, 1.0))
                backoff = min(backoff * 2, 10.0)

    async def _connect(self) -> None:
        redis = get_redis()
        self._pubsub = redis.pubsub()
        # The batches FIRST in the list: Redis confirms the channels in order,
        # so the first confirmation means the batches are flowing. (Phase 7B:
        # the alerts ride the same connection; they need no snapshot.)
        await self._pubsub.subscribe(BATCH_CHANNEL, ALERTS_CHANNEL)
        # Read the snapshot only once Redis CONFIRMS the subscription: from
        # then on every batch reaches us, so none can fall between the two.
        async with asyncio.timeout(5):
            while True:
                message = await self._pubsub.get_message(timeout=1.0)
                if message is not None and message["type"] == "subscribe":
                    break
        moved = self.load(await read_snapshot(redis))
        self._resync_needed = False
        self._live.set()
        logger.info("Quote hub live at seq %s (%d coins, %d changed, %d stream(s) open)", self.seq, len(self.entries), moved, self.count)

    async def _read(self) -> None:
        last_stale_check = 0.0
        loop = asyncio.get_running_loop()
        while True:
            message = await self._pubsub.get_message(ignore_subscribe_messages=True, timeout=STALE_CHECK_SECONDS)
            if message is not None and message["type"] == "message":
                try:
                    data = json.loads(message["data"])
                except ValueError:
                    data = None
                if isinstance(data, dict) and message["channel"] == ALERTS_CHANNEL:
                    self.handle_alerts(data)
                elif isinstance(data, dict):
                    self.handle_batch(data)
                else:
                    logger.warning("Quote hub: ignored a message that isn't a JSON object")
            if self._resync_needed:
                self._resync_needed = False
                moved = self.load(await read_snapshot(get_redis()))
                logger.info("Quote hub resynced after a gap: seq %s, %d coins changed", self.seq, moved)
            if loop.time() - last_stale_check >= STALE_CHECK_SECONDS:
                last_stale_check = loop.time()
                self.check_stale(clock.utc_now())

    async def _drop_pubsub(self) -> None:
        pubsub, self._pubsub = self._pubsub, None
        if pubsub is not None:
            try:
                await pubsub.aclose()
            except (RedisError, OSError):
                pass

    async def close(self) -> None:
        if self._supervisor is not None:
            self._supervisor.cancel()
            try:
                await self._supervisor
            except (asyncio.CancelledError, Exception):
                pass
            self._supervisor = None
        self._live.clear()
        await self._drop_pubsub()


_hub: QuoteHub | None = None


def observe_batch_age(quotes: list) -> None:
    """
    Phase 8: how old the batch's NEWEST price was when it reached this hub
    (the exchange -> ingester -> Redis -> here). Once per batch, 4 a second.
    The text times sort like the times themselves (one format, always UTC).
    """
    newest = None
    for quote in quotes:
        updated_at = quote.get("updatedAt") if isinstance(quote, dict) else None
        if isinstance(updated_at, str) and (newest is None or updated_at > newest):
            newest = updated_at
    if newest is None:
        return  # a heartbeat batch: nothing moved
    try:
        moment = datetime.fromisoformat(newest)
    except ValueError:
        return
    HUB_BATCH_AGE.observe(max((clock.utc_now() - moment).total_seconds(), 0.0))


def get_quote_hub() -> QuoteHub:
    """One hub per process, made on first use (like get_redis())."""
    global _hub
    if _hub is None:
        _hub = QuoteHub()
        register_reader("hub", _hub.read_metrics)  # Phase 8
    return _hub


async def close_quote_hub() -> None:
    global _hub
    if _hub is not None:
        unregister_reader("hub")
        await _hub.close()
        _hub = None
