"""
THE LIVE MARKET, IN THE LEADER'S MEMORY: the latest quote per coin.

    feed --Tick--> MarketState.apply() --> quotes[coin]  (+ "moved" marks)
                                               |
                every 250 ms   take_publish_batch()  -> Redis (app/market/snapshot.py)
                every 5 s      take_persist_batch()  -> quotes_latest (PostgreSQL)

Android analogy: the apps' PriceTicker kept a StateFlow<Map<CoinId, Quote>>.
This is the same map, on the server, owned by exactly ONE process (the
ingester's leader), so nothing here needs a lock: one event loop, one
writer.

CONFLATION ("latest value wins")
Bitcoin may tick ten times in 250 ms. Phones need its price NOW, not ten
historic ones, so a coin is only MARKED as moved, and the batch sends each
marked coin's CURRENT quote once. That's what StateFlow does for a slow
collector, and what Phase 4 does again per phone.

Two separate marks, because the two consumers run at different speeds:
  _to_publish   cleared every 250 ms by the Redis publisher
  _to_persist   cleared every 5 s by the PostgreSQL writer
A failed write puts its marks back (return_*), so nothing is lost: the
next try sends the then-current quote.

WHAT A TICK MAY NOT DO
  - move a coin we don't know (not in the catalogue): ignored, counted
  - carry a price <= 0: ignored, counted
  - go BACK in time: a tick older than the quote we hold is ignored.
    Feeds reorder messages (a reconnect replays, two connections race);
    the newest price must win, whatever order they arrive in.
    One exception: a REAL price always replaces a pretend one (seed,
    simulated), whatever the times (app/market/freshness.py says why).
  - come from the FUTURE (more than 30 s ahead of our clock): ignored. One
    bad timestamp would otherwise freeze the coin, since every real tick
    after it would look "older".

SOURCES (Phase 3): PRIMARY AND FALLBACK
Each coin has a primary source (coin_sources: Coinbase for most coins,
CoinGecko for the rest). A tick from ANOTHER source is used only while the
primary's price is stale (app/market/freshness.py). So when Coinbase is
unreachable, CoinGecko's polled prices take over after 60 s, and the first
Coinbase tick after the outage takes the coin back, a heartbeat included:
"the last trade still stands, as of now" is as good as a trade, so a quiet
coin doesn't wait minutes for its next trade to come home.

A JUMP MUST BE CONFIRMED (the bad-tick filter, Phase 3)
A single trade far from the market (a fat finger, a broken message) must
not reach every phone and fire every alert (Phase 7). A move bigger than

    max(5 %, 50 x the coin's typical move per tick)

is HELD, not applied. The coin's next real tick decides:
    closer to the held price than to the old one  -> the jump was real: the HELD
                                                     tick is applied, then the new
                                                     one is judged as usual
    closer to the old price                       -> it was a bad tick: dropped
A FALLBACK can confirm too: its own price isn't used while the primary is
fresh, but its OPINION counts (a second source agreeing that Bitcoin really
moved). Then the held primary tick is applied, and the fallback's tick is
still refused. Applying the held tick, not the confirming one, matters: a
quiet coin would otherwise sit on CoinGecko's price until its next trade,
since Coinbase's heartbeats only repeat a price we don't hold.
A repeat ("no new trade") never confirms anything: it's the same trade again.
Only a FRESH price is protected: after a stale gap (an outage, a seed price
from months ago) any price is believable, and is applied at once.

AN UNCHANGED PRICE: TIMES MOVE, AND IT'S RE-SENT EVERY 15 s
A tick with the same price only updates the times. But a quiet coin (one
Coinbase trade a minute) would then look stale to every reader of Redis, so
an unchanged quote is marked again once its last SENT version is 15 s old:
its updatedAt reaches phones at least every 15 s, and "stale" only ever
means "we really don't know".

ALERTS (Phase 7A)
Every NEW price the market stores goes to `on_price` (the alert engine),
the held tick of a confirmed jump included: if Bitcoin really was at
70,500 for a moment, "above 70,400" fires, even though the confirming tick
brought it back to 70,300.

CANDLES (Phase 5)
Every price the market ACCEPTS (stored, not a repeat) also goes to the
leader's CandleBuilder (app/market/candles.py), so the history is exactly
the prices phones were shown, without the held fat fingers and the ignored
fallbacks. Except a price that is already OLD when it arrives (more than an
hour): found in the live check, MATIC's CoinGecko price, frozen since
February, became a candle in February (and a partition for it). It was the
coin's price then, but it isn't a trade happening now: history comes from
the exchanges (app/services/candle_sync.py), not from late news.

THE 24 h CHANGE (Phase 5): ONE DEFINITION FOR EVERY SOURCE
Coinbase sends its own open_24h; CoinGecko its own 24 h percentage, from
many exchanges. Switching sources (Coinbase down, CoinGecko takes over) made
the percentage jump although the price didn't. From Phase 5 the leader reads
each coin's price 24 hours ago from our own minute candles every minute
(set_reference_24h), and every source's tick is measured against THAT. The
source's own figure is only the fallback, for a coin without 24 hours of
candles yet.
"""

from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from decimal import Decimal

from app.domain.money import MONEY_CONTEXT
from app.market.candles import CandleBuilder
from app.market.freshness import real_replaces_pretend, stale_after_seconds
from app.market.ticks import Tick

# An unchanged quote is re-sent once its last sent version is this old.
REFRESH_SECONDS = 15.0
# A tick dated further ahead of our clock than this is refused.
MAX_FUTURE = timedelta(seconds=30)
# The bad-tick filter: a move above max(JUMP_FLOOR, JUMP_FACTOR x typical) is held.
JUMP_FLOOR = 0.05
JUMP_FACTOR = 50.0
# A price older than this when it arrives doesn't become a candle (Phase 5).
CANDLE_MAX_AGE = timedelta(hours=1)
# The typical move is an exponential moving average: each accepted move
# counts for 5 %, so it follows the coin's mood over the last ~20 moves.
TYPICAL_MOVE_WEIGHT = 0.05


@dataclass(frozen=True, slots=True)
class LiveQuote:
    """One coin's latest quote. Frozen: a new tick makes a new object."""

    coin_id: str
    price: Decimal
    change_24h_pct: float
    source: str
    quoted_at: datetime  # when it was true (the tick's exchange_time)
    received_at: datetime  # when the ingester got it


def change_pct(price: Decimal, open_24h: Decimal) -> float:
    """(price / open - 1) * 100, rounded to 2 decimals (what the apps show)."""
    ratio = MONEY_CONTEXT.divide(price, open_24h)
    return round(float(ratio - 1) * 100, 2)


def relative_move(old: Decimal, new: Decimal) -> float:
    """|new / old - 1|: 0.05 = a 5 % move, in either direction."""
    return abs(float(MONEY_CONTEXT.divide(new, old)) - 1)


class MarketState:
    def __init__(
        self,
        known_coins: set[str],
        quotes: dict[str, LiveQuote] | None = None,
        last_seq: int = 0,
        primary_sources: dict[str, str] | None = None,
        stale_after: Callable[[str], float] = stale_after_seconds,
        candles: CandleBuilder | None = None,
    ):
        self.known_coins = known_coins
        self.quotes: dict[str, LiveQuote] = {}
        if quotes is not None:
            self.quotes = dict(quotes)
        # coin id -> its primary source ("coinbase"). A coin missing here
        # takes ticks from any source (the simulated market, the tests).
        self.primary_sources: dict[str, str] = {}
        if primary_sources is not None:
            self.primary_sources = dict(primary_sources)
        self._stale_after = stale_after
        # Phase 5: accepted prices -> minute candles; the price 24 hours ago, per coin.
        self.candles = candles
        # Phase 7A: called with every NEW price the market stores (the alert
        # engine, app/ingester/alerts.py). Not for an unchanged price, and
        # never for a held or refused tick.
        self.on_price: Callable[[LiveQuote], None] | None = None
        self.reference_24h: dict[str, Decimal] = {}
        # The sequence number of the last batch written to Redis (or the
        # floor a new leader starts from). See app/market/snapshot.py.
        self.last_seq = last_seq
        self._to_publish: set[str] = set()
        self._to_persist: set[str] = set()
        # quoted_at of each coin's last MARKED version (for the 15 s re-send).
        self._marked_at: dict[str, datetime] = {}
        for coin_id, quote in self.quotes.items():
            self._marked_at[coin_id] = quote.quoted_at
        # The bad-tick filter's memory.
        self._held: dict[str, Tick] = {}
        self._typical_move: dict[str, float] = {}
        # Counters for the leader's log line.
        self.applied = 0
        self.unchanged = 0
        self.refreshed = 0
        self.ignored_unknown = 0
        self.ignored_bad_price = 0
        self.ignored_old = 0
        self.ignored_future = 0
        self.ignored_fallback = 0
        self.ignored_repeat = 0
        self.jumps_held = 0
        self.jumps_confirmed = 0
        self.jumps_rejected = 0
        self.primary_regained = 0  # a primary's heartbeat took a coin back from a fallback
        self.candles_too_old = 0  # accepted prices too old to become candles

    def set_catalogue(self, known_coins: set[str], primary_sources: dict[str, str]) -> None:
        """The leader re-read the catalogue (a coin listed, a source found)."""
        self.known_coins = known_coins
        self.primary_sources = dict(primary_sources)
        for coin_id in list(self._held):
            if coin_id not in known_coins:
                del self._held[coin_id]

    def set_reference_24h(self, prices: dict[str, Decimal]) -> None:
        """Each coin's price 24 hours ago, from the minute candles (the leader, every minute)."""
        self.reference_24h = dict(prices)

    def is_fresh(self, quote: LiveQuote, now: datetime) -> bool:
        return (now - quote.quoted_at).total_seconds() <= self._stale_after(quote.source)

    def jump_limit(self, coin_id: str) -> float:
        typical = self._typical_move.get(coin_id, 0.0)
        return max(JUMP_FLOOR, JUMP_FACTOR * typical)

    def apply(self, tick: Tick, received_at: datetime) -> bool:
        """One tick -> the new quote. True when the coin is MARKED to be sent."""
        coin_id = tick.coin_id
        if coin_id not in self.known_coins:
            self.ignored_unknown = self.ignored_unknown + 1
            return False
        if tick.price <= 0:
            self.ignored_bad_price = self.ignored_bad_price + 1
            return False
        if tick.exchange_time > received_at + MAX_FUTURE:
            self.ignored_future = self.ignored_future + 1
            return False

        current = self.quotes.get(coin_id)
        replacing_pretend = current is not None and real_replaces_pretend(current.source, tick.source)
        if current is not None and tick.exchange_time < current.quoted_at and not replacing_pretend:
            self.ignored_old = self.ignored_old + 1
            return False
        fresh = current is not None and self.is_fresh(current, received_at)

        # A fallback source only while the primary's price is stale. Its
        # opinion may still confirm a held jump of the primary's.
        primary = self.primary_sources.get(coin_id)
        if primary is not None and tick.source != primary and fresh and current.source == primary:
            self.ignored_fallback = self.ignored_fallback + 1
            held = self._held.get(coin_id)
            if held is not None and not tick.is_repeat and abs(tick.price - held.price) < abs(tick.price - current.price):
                del self._held[coin_id]
                self.jumps_confirmed = self.jumps_confirmed + 1
                return self._store(held, received_at, current)
            return False

        # The primary confirming its last trade while a FALLBACK holds the
        # coin ("Coinbase's last trade is still the latest, as of now") is as
        # good as a trade: judged like one, jump filter included. Found in the
        # live check: a quiet coin that CoinGecko took at start-up (Coinbase's
        # snapshot ticker was older) stayed on CoinGecko until its next trade,
        # because every heartbeat repeated a price we didn't hold.
        if tick.is_repeat and primary is not None and tick.source == primary and current is not None and current.source != primary:
            tick = replace(tick, is_repeat=False)
            self.primary_regained = self.primary_regained + 1

        # A repeat confirms the price we HOLD; it never moves it.
        if tick.is_repeat and (current is None or current.price != tick.price):
            self.ignored_repeat = self.ignored_repeat + 1
            return False

        # The bad-tick filter (real ticks only, against a fresh price only;
        # a pretend price is never "protected" from the first real one: the
        # seed's numbers may be months away from today's market).
        if not tick.is_repeat:
            held = self._held.pop(coin_id, None)
            if current is not None and fresh and not replacing_pretend:
                if held is not None:
                    if abs(tick.price - held.price) < abs(tick.price - current.price):
                        # The jump was real: the held tick first, then this one
                        # by the usual rules (it may be a fallback, or older).
                        self.jumps_confirmed = self.jumps_confirmed + 1
                        self._store(held, received_at, current)
                        self.apply(tick, received_at)
                        return True
                    self.jumps_rejected = self.jumps_rejected + 1
                move = relative_move(current.price, tick.price)
                if move > self.jump_limit(coin_id):
                    self._held[coin_id] = tick
                    self.jumps_held = self.jumps_held + 1
                    return False
                if move > 0:
                    typical = self._typical_move.get(coin_id, 0.0)
                    self._typical_move[coin_id] = typical * (1 - TYPICAL_MOVE_WEIGHT) + move * TYPICAL_MOVE_WEIGHT

        return self._store(tick, received_at, current)

    def _store(self, tick: Tick, received_at: datetime, current: LiveQuote | None) -> bool:
        """The tick passed every rule: it becomes the coin's quote. True when marked."""
        coin_id = tick.coin_id
        if self.candles is not None and not tick.is_repeat:
            if tick.exchange_time >= received_at - CANDLE_MAX_AGE:
                self.candles.add(coin_id, tick.price, tick.exchange_time, tick.size)
            else:
                self.candles_too_old = self.candles_too_old + 1
        # The 24 h change: against our own candle of 24 hours ago (Phase 5),
        # else the source's open_24h, else the last known change (or 0 for a
        # brand-new coin).
        reference = self.reference_24h.get(coin_id)
        if reference is not None and reference > 0:
            change = change_pct(tick.price, reference)
        elif tick.open_24h is not None and tick.open_24h > 0:
            change = change_pct(tick.price, tick.open_24h)
        elif current is not None:
            change = current.change_24h_pct
        else:
            change = 0.0

        if (
            current is not None
            and current.price == tick.price
            and current.change_24h_pct == change
            and current.source == tick.source
        ):
            # Same price: only the times move. Marked again only once the
            # last SENT version is REFRESH_SECONDS old (see the top).
            self.quotes[coin_id] = replace(current, quoted_at=tick.exchange_time, received_at=received_at)
            self.unchanged = self.unchanged + 1
            last_marked = self._marked_at.get(coin_id)
            if last_marked is None or (tick.exchange_time - last_marked).total_seconds() >= REFRESH_SECONDS:
                self._mark(coin_id, tick.exchange_time)
                self.refreshed = self.refreshed + 1
                return True
            return False

        quote = LiveQuote(
            coin_id=coin_id,
            price=tick.price,
            change_24h_pct=change,
            source=tick.source,
            quoted_at=tick.exchange_time,
            received_at=received_at,
        )
        self.quotes[coin_id] = quote
        self._mark(coin_id, tick.exchange_time)
        self.applied = self.applied + 1
        if self.on_price is not None:
            self.on_price(quote)
        return True

    def _mark(self, coin_id: str, quoted_at: datetime) -> None:
        self._to_publish.add(coin_id)
        self._to_persist.add(coin_id)
        self._marked_at[coin_id] = quoted_at

    # --- For the Redis publisher (every publish_interval_ms) -----------------

    def take_publish_batch(self) -> list[LiveQuote]:
        """The CURRENT quote of every coin that moved since the last batch; clears the marks."""
        batch = []
        for coin_id in sorted(self._to_publish):  # sorted: the same moves give the same message
            batch.append(self.quotes[coin_id])
        self._to_publish = set()
        return batch

    def return_publish_batch(self, batch: list[LiveQuote]) -> None:
        """The write failed: mark those coins again (the next batch sends their latest price)."""
        for quote in batch:
            self._to_publish.add(quote.coin_id)

    def mark_all_for_publish(self) -> None:
        """Redis lost the snapshot (restarted, flushed): send every coin again."""
        for coin_id in self.quotes:
            self._to_publish.add(coin_id)

    # --- For the PostgreSQL writer (every persist_interval_seconds) ----------

    def mark_all_for_persist(self) -> None:
        """A new leader saves every coin once (it may have started from Redis's fresher prices)."""
        for coin_id in self.quotes:
            self._to_persist.add(coin_id)

    def take_persist_batch(self) -> list[LiveQuote]:
        batch = []
        for coin_id in sorted(self._to_persist):
            batch.append(self.quotes[coin_id])
        self._to_persist = set()
        return batch

    def return_persist_batch(self, batch: list[LiveQuote]) -> None:
        for quote in batch:
            self._to_persist.add(quote.coin_id)

    def pending_counts(self) -> tuple[int, int]:
        """(coins waiting for Redis, coins waiting for PostgreSQL), for tests and logs."""
        return len(self._to_publish), len(self._to_persist)
