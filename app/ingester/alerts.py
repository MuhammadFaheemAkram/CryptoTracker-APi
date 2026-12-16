"""
THE ALERT ENGINE, inside the leading ingester (Phase 7A).

    every accepted price ──> on_quote() ──> AlertBook.check()   in memory, microseconds
                                              │ fired / re-armed: PENDING
    every 250 ms  step() ──> flush()  ──> ONE statement per kind (app/ingester/alert_store.py)
                                      ──> announce: Redis -> the worker's push, the stream (Phase 7B)
                         ──> sync()   every 1 s: what the API changed (new, edited, paused)
                         ──> rates    every 60 s: today's FX rates
                         ──> reload   every 10 min: the whole book again, in pages (a backstop)

WHY HERE, AND WHY ON EVERY PRICE
The leader is the one process that sees EVERY accepted price (after the
bad-tick filter: a fat-finger trade that is held and dropped never fires an
alert). Checking at the price, not at the 250 ms batches, means a spike that
touches 70,000 and falls back within 100 ms still fires "above 70,000": the
price really was there.

WHY THE DATABASE WRITE IS NOT ON THE PRICE PATH
A tick is microseconds of work; a PostgreSQL round trip is a millisecond. So
a tick only decides, in memory, and the decision waits (PENDING) for the
next flush, at most 250 ms later, which writes every firing of that moment
in one statement. The database then decides whether each firing still holds
(app/ingester/alert_store.py: same version, still active, still armed).

HOW THE API'S CHANGES ARRIVE: polling, every second
The API writes an alert and bumps its updated_at; the leader asks "what
changed since my last look, minus 10 s?" every second. One indexed query,
~0.1 ms. (The plan said "through Redis". Polling the database, which is the
truth anyway, has no message to lose and keeps working while Redis is down;
re-reading the last 10 s covers a transaction that committed after a later
one, and the versions make re-reading harmless.) A DELETED alert can't be
seen this way: it stays in memory until it would fire, and then the firing
finds no row and the book forgets it. The reload every 10 minutes cleans up
the rest.

NO ALERT STORM AFTER AN OUTAGE
  - Prices LOADED at startup (quotes_latest, Redis) are checked only if they
    are still fresh (a takeover within seconds); minutes or hours old, never.
    Prices that ARRIVE are.
  - A price that was already stale when it arrived (an exchange replaying
    old trades after a reconnect) isn't checked either, nor a seed price
    (the apps' bundled numbers, not a trade).
  - So after an outage the first fresh price is checked, once: each alert
    whose condition it meets fires once and leaves the book; nothing fires
    for prices nobody saw.
"""

import asyncio
import logging
import time
import uuid
from collections.abc import Callable
from dataclasses import replace
from datetime import datetime, timedelta
from decimal import Decimal

from app.core.tracing import span
from app.domain.alert_book import AlertBook, Crossings, Firing, WatchedAlert
from app.domain.alert_messages import alert_message
from app.ingester.alert_store import FireRequest, fire, load_alert_pages, load_changed_alerts, load_rates, rearm
from app.ingester.announcer import AlertAnnouncer, FiredNotification
from app.ingester.leader import LeaderLock
from app.market.freshness import is_stale
from app.market.state import LiveQuote, MarketState

logger = logging.getLogger(__name__)

# The sync re-reads this much before its last look (see the top).
SYNC_OVERLAP = timedelta(seconds=10)
# The seed's prices are the apps' bundled numbers, not trades: never a reason to notify.
NOT_FOR_ALERTS = ("seed",)
# One statement fires at most this many alerts (a crash of the whole market
# fires many at once; arrays of thousands are fine, of millions not).
FIRE_CHUNK = 2_000


def percent_decimal(value: float) -> Decimal:
    """The 24 h change, a float, as a Decimal of its 2-decimal text (Decimal(float) keeps binary noise)."""
    return Decimal(f"{value:.2f}")


class AlertWatcher:
    def __init__(
        self,
        lock: LeaderLock,
        now: Callable[[], datetime],
        sync_seconds: float = 1.0,
        rates_seconds: float = 60.0,
        reload_seconds: float = 600.0,
        announcer: AlertAnnouncer | None = None,
        push_sweep_after_seconds: float = 5.0,
    ):
        self.lock = lock
        # Phase 7B: told after every flush that fired something (None: tests of 7A).
        self.announcer = announcer
        self.push_sweep_after = timedelta(seconds=push_sweep_after_seconds)
        self.now = now
        self.sync_seconds = sync_seconds
        self.rates_seconds = rates_seconds
        self.reload_seconds = reload_seconds
        self.book = AlertBook()
        self.state: MarketState | None = None
        self.rates: dict[str, Decimal] = {"USD": Decimal(1)}
        self._fired: list[tuple[Firing, LiveQuote]] = []
        self._rearmed: list[WatchedAlert] = []
        self._last_sync: datetime | None = None
        self._next_sync = 0.0
        self._next_rates = 0.0
        self._next_reload = 0.0
        # Counters for the summary log and the tests.
        self.checks = 0
        self.check_seconds = 0.0
        self.fired = 0
        self.refused = 0
        self.rearmed = 0
        self.skipped_stale = 0

    # ------------------------------------------------------------ lifecycle

    async def start(self, state: MarketState) -> None:
        """A new leader: the rates and every active alert. Nothing is checked until the first price (see the top)."""
        self.state = state
        self.rates = await load_rates(self.lock, self.now().date())
        await self.reload()
        moment = time.monotonic()
        self._next_rates = moment + self.rates_seconds
        self._next_sync = moment + self.sync_seconds
        self._next_reload = moment + self.reload_seconds

    async def reload(self) -> None:
        """
        A new book from the database, page by page. Between pages the
        connection serves the other loops and the event loop serves prices
        (they keep using the OLD book until the swap). An alert that a price
        fires in the old book meanwhile is still armed in the new one: it may
        be found twice, and the database refuses the second firing.
        """
        started = self.now()
        book = AlertBook()
        async for page in load_alert_pages(self.lock):
            for alert in page:
                book.put(alert)
            await asyncio.sleep(0)  # let prices and the other loops in
        self.book = book
        self._last_sync = started
        logger.info("Alerts: %s watched.", len(book))

    async def step(self) -> None:
        """Every 250 ms: write what prices decided, then look for changes (each on its own timer)."""
        await self.flush()
        moment = time.monotonic()
        if moment >= self._next_reload:
            self._next_reload = moment + self.reload_seconds
            await self.reload()
            self._check_all()
        elif moment >= self._next_sync:
            self._next_sync = moment + self.sync_seconds
            await self.sync()
        if moment >= self._next_rates:
            self._next_rates = moment + self.rates_seconds
            self.rates = await load_rates(self.lock, self.now().date())

    # ------------------------------------------------------------ prices

    def on_quote(self, quote: LiveQuote) -> None:
        """A price the market just accepted (app/ingester/engine.py calls this for every one)."""
        if quote.source in NOT_FOR_ALERTS or is_stale(quote.source, quote.quoted_at, quote.received_at):
            self.skipped_stale = self.skipped_stale + 1
            return
        started = time.perf_counter()
        crossings = self.book.check(quote.coin_id, quote.price, percent_decimal(quote.change_24h_pct), self.rates)
        self.check_seconds = self.check_seconds + (time.perf_counter() - started)
        self.checks = self.checks + 1
        self._queue(crossings, quote)

    def _queue(self, crossings: Crossings, quote: LiveQuote) -> None:
        for firing in crossings.fired:
            self._fired.append((firing, quote))
        self._rearmed.extend(crossings.rearmed)

    def _check_coins(self, coins: set[str]) -> None:
        """
        New or changed alerts are checked against the coin's CURRENT price
        at once, if that price is fresh now: "above 70,000" made while
        Bitcoin is at 71,000 fires within a second, not at the next trade.
        """
        if self.state is None:
            return
        now = self.now()
        for coin_id in coins:
            quote = self.state.quotes.get(coin_id)
            if quote is None or quote.source in NOT_FOR_ALERTS or is_stale(quote.source, quote.quoted_at, now):
                continue
            crossings = self.book.check(coin_id, quote.price, percent_decimal(quote.change_24h_pct), self.rates)
            self._queue(crossings, quote)

    def _check_all(self) -> None:
        self._check_coins(self.book.coins())

    # ------------------------------------------------------------ database

    async def sync(self) -> int:
        """What the API changed since the last look. Returns how many rows changed the book."""
        started = self.now()
        since = (self._last_sync or started) - SYNC_OVERLAP
        changed = 0
        touched = set()
        for alert in await load_changed_alerts(self.lock, since):
            if self.book.put(alert):
                changed = changed + 1
                touched.add(alert.coin_id)
        self._last_sync = started
        self._check_coins(touched)
        return changed

    async def flush(self) -> tuple[int, int]:
        """Write the pending firings and re-armings. Returns (fired, armed again)."""
        fired = 0
        armed = 0
        announced: list[FiredNotification] = []
        if len(self._fired) > 0:
            # Phase 8: one trace per moment that fires (always kept): the
            # statement, the announcement, and the worker's push as its child.
            with span("alerts.fire", {"alerts.pending": len(self._fired)}):
                while len(self._fired) > 0:
                    chunk = self._fired[:FIRE_CHUNK]
                    del self._fired[:FIRE_CHUNK]
                    fired = fired + await self._fire(chunk, announced)
                if len(announced) > 0 and self.announcer is not None:
                    # After the commit (each statement commits on its own): the
                    # worker and the stream can only be told about rows that exist.
                    await self.announcer.announce(announced)
        if len(self._rearmed) > 0:
            pending = self._rearmed
            self._rearmed = []
            done = await rearm(self.lock, pending, self.now())
            for alert in pending:
                new_version = done.get(alert.id)
                if new_version is None:
                    self.book.forget_if_version(alert.id, alert.version)
                    continue
                self.book.put(replace(alert, version=new_version, armed=True))
                armed = armed + 1
            self.rearmed = self.rearmed + armed
        return fired, armed

    async def _fire(self, chunk: list[tuple[Firing, LiveQuote]], announced: list[FiredNotification]) -> int:
        requests = []
        for firing, quote in chunk:
            title, body, data = alert_message(firing, quote.price, quote.change_24h_pct)
            requests.append(
                FireRequest(
                    alert=firing.alert,
                    value=firing.value,
                    notification_id=uuid.uuid4(),
                    title=title,
                    body=body,
                    data=data,
                    quoted_at=quote.quoted_at,
                )
            )
        now = self.now()
        done = await fire(self.lock, requests, now, self.push_sweep_after)
        count = 0
        for request in requests:
            alert = request.alert
            outcome = done.get(alert.id)
            if outcome is None:
                # Edited, paused or deleted meanwhile: the database said no.
                self.book.forget_if_version(alert.id, alert.version)
                self.refused = self.refused + 1
                continue
            new_version, new_status = outcome
            self.book.put(replace(alert, version=new_version, status=new_status, armed=False))
            announced.append(
                FiredNotification(
                    id=request.notification_id,
                    user_id=alert.user_id,
                    alert_id=alert.id,
                    coin_id=alert.coin_id,
                    title=request.title,
                    body=request.body,
                    data=request.data,
                    quoted_at=request.quoted_at,
                    created_at=now,
                )
            )
            count = count + 1
        self.fired = self.fired + count
        return count

    def summary(self) -> str:
        counts = self.book.counts()
        average = 0.0
        if self.checks > 0:
            average = self.check_seconds / self.checks * 1_000_000
        return (
            f"{counts['armed']} armed, {counts['waiting']} waiting to re-arm; "
            f"{self.checks} prices checked ({average:.1f} µs each), {self.skipped_stale} stale skipped; "
            f"{self.fired} fired, {self.refused} refused by the database, {self.rearmed} re-armed"
        )

