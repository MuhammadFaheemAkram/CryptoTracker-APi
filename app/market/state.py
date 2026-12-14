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
  - carry a price <= 0: ignored, counted (Phase 3 adds a filter for jumps
    that are far too big)
  - go BACK in time: a tick older than the quote we hold is ignored.
    Feeds reorder messages (a reconnect replays, two connections race);
    the newest price must win, whatever order they arrive in.
A tick with the same price and change updates the times but marks nothing:
sending an unchanged price to every phone is pure waste.
"""

from dataclasses import dataclass, replace
from datetime import datetime
from decimal import Decimal

from app.domain.money import MONEY_CONTEXT
from app.market.ticks import Tick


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


class MarketState:
    def __init__(self, known_coins: set[str], quotes: dict[str, LiveQuote] | None = None, last_seq: int = 0):
        self.known_coins = known_coins
        self.quotes: dict[str, LiveQuote] = {}
        if quotes is not None:
            self.quotes = dict(quotes)
        # The sequence number of the last batch written to Redis (or the
        # floor a new leader starts from). See app/market/snapshot.py.
        self.last_seq = last_seq
        self._to_publish: set[str] = set()
        self._to_persist: set[str] = set()
        # Counters for the leader's log line.
        self.applied = 0
        self.unchanged = 0
        self.ignored_unknown = 0
        self.ignored_bad_price = 0
        self.ignored_old = 0

    def apply(self, tick: Tick, received_at: datetime) -> bool:
        """One tick -> the new quote. True when the coin MOVED (and is marked)."""
        if tick.coin_id not in self.known_coins:
            self.ignored_unknown = self.ignored_unknown + 1
            return False
        if tick.price <= 0:
            self.ignored_bad_price = self.ignored_bad_price + 1
            return False

        current = self.quotes.get(tick.coin_id)
        if current is not None and tick.exchange_time < current.quoted_at:
            self.ignored_old = self.ignored_old + 1
            return False

        # The 24 h change: from the source's open_24h when it gives one,
        # otherwise the last known change (or 0 for a brand-new coin).
        if tick.open_24h is not None and tick.open_24h > 0:
            change = change_pct(tick.price, tick.open_24h)
        elif current is not None:
            change = current.change_24h_pct
        else:
            change = 0.0

        if current is not None and current.price == tick.price and current.change_24h_pct == change:
            # Same price: only the times move. Not marked: nothing to send.
            self.quotes[tick.coin_id] = replace(current, quoted_at=tick.exchange_time, received_at=received_at, source=tick.source)
            self.unchanged = self.unchanged + 1
            return False

        self.quotes[tick.coin_id] = LiveQuote(
            coin_id=tick.coin_id,
            price=tick.price,
            change_24h_pct=change,
            source=tick.source,
            quoted_at=tick.exchange_time,
            received_at=received_at,
        )
        self._to_publish.add(tick.coin_id)
        self._to_persist.add(tick.coin_id)
        self.applied = self.applied + 1
        return True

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
