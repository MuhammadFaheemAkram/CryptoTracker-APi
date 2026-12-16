"""
THE MARKET ENGINE: what the leader does while it leads.

    start()                 load the catalogue + the freshest prices we have
                            (Redis's snapshot if it's newer than quotes_latest)
    run(stop) = five tasks on one event loop:

      consume    async for tick in feed.ticks(): state.apply(tick)
      publish    every 250 ms: what moved -> Redis (snapshot + batch channel)
      persist    every 5 s:    what moved -> quotes_latest, and the open
                               minute candles -> candles_1m (Phase 5)
      watch      every 1 s:    is the advisory lock still ours?
      reference  every 60 s:   each coin's price 24 hours ago, from the
                               minute candles (the 24 h change, Phase 5)
      alerts     every 250 ms: the alerts that prices fired -> PostgreSQL,
                               and what the API changed (Phase 7A,
                               app/ingester/alerts.py)
      catalogue  every 60 s:   did the coins or their sources change (the
                               worker listed a coin, found a renamed symbol
                               on Coinbase)? Then the feeds are REBUILT in
                               place: consume swaps them, nothing restarts.

    When any task fails, all stop. Two failures are expected, and the
    process simply goes back to standby (app/ingester/__main__.py):
      LeadershipLost   the lock or its connection is gone
      FencedError      Redis has seen a newer leader's term
    A graceful stop (SIGTERM) sends what's left (one last publish + persist)
    and releases the lock, so the standby continues from the exact last price.

WHY THE TICKS DON'T GO STRAIGHT TO REDIS
A tick is a few microseconds of work in memory. A Redis round trip is ~100
microseconds, and an exchange can send thousands of ticks per second (Phase
3). Applying in memory and sending every 250 ms means Redis and every phone
see at most 4 batches per second, each holding only the coins that moved,
each coin once with its LATEST price (conflation, app/market/state.py).
250 ms is well under what a person notices on a price, and well over what
costs anything.

REDIS DOWN?
The leader keeps leading: prices keep moving in memory and keep being saved
to PostgreSQL every 5 s, and the API serves those. Each failed publish puts
its coins back, so the first successful one after the outage sends the
latest price of everything that moved meanwhile. The warning is logged once
per outage, not 4 times a second.
"""

import asyncio
import logging
import time
from collections.abc import Callable
from datetime import datetime, timedelta
from decimal import Decimal

from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.core import clock
from app.core.metrics import FEED_LAG
from app.ingester.alerts import AlertWatcher
from app.ingester.candle_store import PartitionGuard, load_reference_24h, save_candles
from app.ingester.leader import LeaderLock
from app.ingester.quote_store import CatalogueCoin, catalogue_fingerprint, load_catalogue, load_quotes, save_quotes
from app.market.candles import CandleBuilder
from app.market.freshness import is_stale
from app.market.snapshot import WriteResult, read_snapshot, write_batch
from app.market.state import LiveQuote, MarketState
from app.market.ticks import MarketFeed

logger = logging.getLogger(__name__)

SUMMARY_EVERY_SECONDS = 60.0

FeedFactory = Callable[[list[CatalogueCoin], MarketState], MarketFeed]
PrimarySources = Callable[[list[CatalogueCoin]], dict[str, str]]


def no_primary_sources(catalogue: list[CatalogueCoin]) -> dict[str, str]:
    """The simulated market (and most tests): one source, no primary/fallback rules."""
    return {}


def quote_from_snapshot(entry: dict, received_at: datetime) -> LiveQuote:
    """A quote as Redis holds it (app/market/snapshot.py's quote_json) -> LiveQuote."""
    return LiveQuote(
        coin_id=entry["coinId"],
        price=Decimal(entry["price"]),
        change_24h_pct=float(entry["change24hPct"]),
        source=entry["source"],
        quoted_at=datetime.fromisoformat(entry["updatedAt"]),
        received_at=received_at,
    )


def observe_feed_lag(batch: list[LiveQuote], now: datetime) -> None:
    """
    Phase 8: exchange time -> published, per price in the batch (a few dozen
    a second: cheap). Stale prices are left out: they're not LATE, they're
    OLD (a quiet MATIC, the seed's prices before the first trade), and
    ct_market_quotes_stale counts them instead.
    """
    for quote in batch:
        if not is_stale(quote.source, quote.quoted_at, now):
            FEED_LAG.labels(quote.source).observe(max((now - quote.quoted_at).total_seconds(), 0.0))


class MarketEngine:
    def __init__(
        self,
        lock: LeaderLock,
        redis: Redis,
        feed_factory: FeedFactory,
        publish_interval_seconds: float,
        persist_interval_seconds: float,
        check_interval_seconds: float,
        now: Callable[[], datetime] | None = None,
        primary_sources: PrimarySources = no_primary_sources,
        catalogue_check_seconds: float = 60.0,
        partition_guard: PartitionGuard | None = None,
        reference_interval_seconds: float = 60.0,
        alerts: AlertWatcher | None = None,
        alert_interval_seconds: float = 0.25,
    ):
        self.lock = lock
        self.redis = redis
        self.feed_factory = feed_factory
        self.publish_interval_seconds = publish_interval_seconds
        self.persist_interval_seconds = persist_interval_seconds
        self.check_interval_seconds = check_interval_seconds
        self._now = now
        self._primary_sources = primary_sources
        self.catalogue_check_seconds = catalogue_check_seconds
        # Phase 5: candles are built only with a partition guard (the real
        # ingester; most engine tests leave them out).
        self.partition_guard = partition_guard
        self.reference_interval_seconds = reference_interval_seconds
        # Phase 7A: the alert engine (the real ingester; most engine tests leave it out).
        self.alerts = alerts
        self.alert_interval_seconds = alert_interval_seconds
        self.candles: CandleBuilder | None = None
        self.candles_written = 0
        self.state: MarketState | None = None
        self.catalogue: list[CatalogueCoin] = []
        self._fingerprint: tuple = ()
        self.feed: MarketFeed | None = None
        self.feed_rebuilds = 0
        self._rebuild = asyncio.Event()
        self.batches_published = 0
        self._redis_failing = False
        self._next_summary: float | None = None

    def now(self) -> datetime:
        if self._now is not None:
            return self._now()
        return clock.utc_now()

    @property
    def term(self) -> int:
        if self.lock.term is None:
            raise RuntimeError("not leading")
        return self.lock.term

    async def start(self) -> MarketState:
        """
        The new leader's starting point:
          1. the catalogue (which coins to follow)
          2. quotes_latest (saved every 5 s) and its highest seq
          3. Redis's snapshot, if its seq is at least that high: it's up to
             5 s fresher (the old leader published every 250 ms)
        Then EVERY coin is marked, for both writers: Redis's snapshot is
        complete after this leader's first batch, and quotes_latest catches
        up with Redis's fresher prices at the first save, whatever happened
        before.
        """
        self.catalogue = await load_catalogue(self.lock)
        self._fingerprint = catalogue_fingerprint(self.catalogue)
        known = set()
        for coin in self.catalogue:
            known.add(coin.coin_id)

        quotes, saved_seq = await load_quotes(self.lock)
        last_seq = saved_seq
        try:
            snapshot = await read_snapshot(self.redis)
        except (RedisError, OSError) as error:
            logger.warning("Starting without Redis's snapshot (%s): using quotes_latest.", type(error).__name__)
            snapshot = None
        if snapshot is not None and snapshot.seq >= saved_seq:
            received_at = self.now()
            for coin_id, entry in snapshot.quotes.items():
                quotes[coin_id] = quote_from_snapshot(entry, received_at)
            last_seq = snapshot.seq

        followed = {}
        for coin_id, quote in quotes.items():
            if coin_id in known:
                followed[coin_id] = quote
        if self.partition_guard is not None:
            self.candles = CandleBuilder()
        self.state = MarketState(
            known_coins=known,
            quotes=followed,
            last_seq=last_seq,
            primary_sources=self._primary_sources(self.catalogue),
            candles=self.candles,
        )
        self.state.mark_all_for_publish()
        self.state.mark_all_for_persist()
        if self.alerts is not None:
            await self.alerts.start(self.state)
            self.state.on_price = self.alerts.on_quote
        if self.partition_guard is not None:
            today = self.now().date()
            await self.partition_guard.ensure({today - timedelta(days=1), today})
            await self.refresh_reference()
        return self.state

    async def refresh_reference(self) -> None:
        """Each coin's price 24 hours ago, from candles_1m (raises LeadershipLost)."""
        assert self.state is not None
        self.state.set_reference_24h(await load_reference_24h(self.lock, self.now()))

    async def publish(self) -> WriteResult | None:
        """
        One batch to Redis: the coins that moved since the last one (or only
        a heartbeat when none did). Raises FencedError. Returns None when
        Redis is unreachable (the coins stay marked for the next try).
        """
        assert self.state is not None
        batch = self.state.take_publish_batch()
        try:
            result = await write_batch(self.redis, self.term, self.state.last_seq + 1, self.now(), batch)
        except (RedisError, OSError) as error:
            self.state.return_publish_batch(batch)
            if not self._redis_failing:
                logger.warning("Redis unreachable (%s): prices keep moving and are saved to PostgreSQL.", type(error).__name__)
                self._redis_failing = True
            return None
        if self._redis_failing:
            logger.info("Redis is back: publishing again.")
            self._redis_failing = False
        if result.published:
            self.state.last_seq = result.seq
            self.batches_published = self.batches_published + 1
            observe_feed_lag(batch, self.now())
        if result.snapshot_was_missing and len(batch) < len(self.state.quotes):
            # Redis had lost the hash: only this batch's coins are in it now.
            logger.warning("Redis's market snapshot was missing: sending every coin again.")
            self.state.mark_all_for_publish()
        return result

    async def persist(self) -> int:
        """
        The coins that moved since the last save -> quotes_latest, then the
        open minutes -> candles_1m. Raises LeadershipLost.
        """
        assert self.state is not None
        batch = self.state.take_persist_batch()
        if len(batch) > 0:
            try:
                await save_quotes(self.lock, batch, self.state.last_seq)
            except BaseException:
                self.state.return_persist_batch(batch)
                raise
        await self.persist_candles()
        return len(batch)

    async def persist_candles(self) -> int:
        """The open minutes since the last write -> candles_1m (one upsert)."""
        if self.candles is None or self.partition_guard is None:
            return 0
        candles = self.candles.take()
        if len(candles) == 0:
            return 0
        days = set()
        for candle in candles:
            days.add(candle.bucket_start.date())
        try:
            await self.partition_guard.ensure(days)
        except Exception as error:  # noqa: BLE001 - a separate session: the market goes on, the minutes wait
            self.candles.put_back(candles)
            logger.warning("Minute candles not written: their partition couldn't be created (%s).", type(error).__name__)
            return 0
        try:
            await save_candles(self.lock, candles)
        except BaseException:
            self.candles.put_back(candles)
            raise
        self.candles_written = self.candles_written + len(candles)
        return len(candles)

    async def check_catalogue(self) -> bool:
        """
        Re-read the catalogue and its sources. Changed -> the market state
        learns the new coins and primaries, and consume rebuilds the feeds.
        """
        assert self.state is not None
        catalogue = await load_catalogue(self.lock)
        fingerprint = catalogue_fingerprint(catalogue)
        self.catalogue = catalogue  # the sparklines may have changed: keep the latest
        if fingerprint == self._fingerprint:
            return False
        self._fingerprint = fingerprint
        known = set()
        for coin in catalogue:
            known.add(coin.coin_id)
        self.state.set_catalogue(known, self._primary_sources(catalogue))
        self._rebuild.set()
        logger.info("The catalogue or its sources changed (%s coins): rebuilding the feeds.", len(known))
        return True

    async def run(self, stop: asyncio.Event) -> None:
        """Lead until `stop` is set (graceful) or leadership is lost (raises)."""
        state = await self.start()
        logger.info("Leading as term %s: %s coins, starting after seq %s.", self.term, len(state.quotes), state.last_seq)
        await self.publish()  # the complete snapshot, at once

        # The feed can be cancelled at any moment (it only touches memory).
        # The three loops CAN'T: cancelling one in the middle of its INSERT
        # leaves the leader's connection in an unknown state, and SQLAlchemy
        # refuses to use it again (PendingRollbackError), so the final save
        # of a graceful stop would fail. They check `stop` BETWEEN writes.
        consume = asyncio.create_task(self._consume(), name="consume")
        loops = [
            asyncio.create_task(self._every(self.publish_interval_seconds, self._publish_and_report, stop), name="publish"),
            asyncio.create_task(self._every(self.persist_interval_seconds, self.persist, stop), name="persist"),
            asyncio.create_task(self._every(self.check_interval_seconds, self.lock.check, stop), name="watch"),
            asyncio.create_task(self._every(self.catalogue_check_seconds, self.check_catalogue, stop), name="catalogue"),
        ]
        if self.partition_guard is not None:
            loops.append(asyncio.create_task(self._every(self.reference_interval_seconds, self.refresh_reference, stop), name="reference"))
        if self.alerts is not None:
            loops.append(asyncio.create_task(self._every(self.alert_interval_seconds, self.alerts.step, stop), name="alerts"))
        stopper = asyncio.create_task(stop.wait(), name="stop")
        workers = [consume] + loops
        try:
            done, _ = await asyncio.wait(workers + [stopper], return_when=asyncio.FIRST_COMPLETED)
            failure = None
            for task in workers:
                if task not in done:
                    continue
                if task.exception() is not None:
                    failure = task.exception()
                elif not stop.is_set():  # a loop only ends by itself when stopping
                    failure = RuntimeError(f"the {task.get_name()} task ended")
                if failure is not None:
                    break
            if failure is not None:
                # Leadership is lost (or a bug): nothing more may be written.
                raise failure
            # Graceful stop: the feed now, the loops after their current write.
            consume.cancel()
            await asyncio.gather(consume, return_exceptions=True)
            await asyncio.gather(*loops)
        finally:
            for task in workers + [stopper]:
                task.cancel()
            await asyncio.gather(*workers, stopper, return_exceptions=True)

        # Hand over the exact last prices, and the alerts they fired.
        await self.publish()
        await self.persist()
        if self.alerts is not None:
            await self.alerts.flush()
        logger.info("Stopped leading (term %s) after seq %s.", self.term, state.last_seq)

    async def _consume(self) -> None:
        """
        The current feed's ticks -> the market state. When check_catalogue()
        asks for a rebuild, the running feed is cancelled (it only touches
        memory and its own connections) and a new one starts from the
        current state: the market continues, with the new coins and sources.
        """
        assert self.state is not None
        while True:
            self._rebuild.clear()
            self.feed = self.feed_factory(self.catalogue, self.state)
            logger.info("Feed '%s' started.", self.feed.name)
            feeding = asyncio.create_task(self._feed_into_state(self.feed), name="feed")
            rebuild = asyncio.create_task(self._rebuild.wait(), name="rebuild")
            try:
                await asyncio.wait([feeding, rebuild], return_when=asyncio.FIRST_COMPLETED)
                if feeding.done():
                    feeding.result()  # a feed's error ends leadership loudly
                    raise RuntimeError(f"the feed '{self.feed.name}' ended")
            finally:
                for task in [feeding, rebuild]:
                    task.cancel()
                await asyncio.gather(feeding, rebuild, return_exceptions=True)
            self.feed_rebuilds = self.feed_rebuilds + 1

    async def _feed_into_state(self, feed: MarketFeed) -> None:
        assert self.state is not None
        async for tick in feed.ticks():
            self.state.apply(tick, self.now())

    async def _every(self, seconds: float, action, stop: asyncio.Event) -> None:
        """`action` every `seconds`, until `stop` is set: then return BETWEEN two actions."""
        while not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), timeout=seconds)
            except TimeoutError:
                await action()

    async def _publish_and_report(self) -> None:
        await self.publish()
        now = time.monotonic()
        if self._next_summary is None:
            self._next_summary = now + SUMMARY_EVERY_SECONDS
        elif now >= self._next_summary:
            self._next_summary = now + SUMMARY_EVERY_SECONDS
            self._log_summary()

    def _log_summary(self) -> None:
        state = self.state
        assert state is not None
        logger.info(
            "Market (term %s): seq %s, %s batches, %s moves, %s unchanged (%s re-sent); "
            "jumps: %s held / %s confirmed / %s dropped; %s taken back by a primary's heartbeat; ignored: %s unknown / %s bad price / %s out of order / "
            "%s future / %s fallback / %s repeat.",
            self.term, state.last_seq, self.batches_published, state.applied, state.unchanged, state.refreshed,
            state.jumps_held, state.jumps_confirmed, state.jumps_rejected, state.primary_regained,
            state.ignored_unknown, state.ignored_bad_price, state.ignored_old,
            state.ignored_future, state.ignored_fallback, state.ignored_repeat,
        )
        if self.candles is not None:
            logger.info(
                "Candles: %s prices -> %s minute rows written; %s coins with a 24 h reference.",
                self.candles.prices, self.candles_written, len(state.reference_24h),
            )
        if self.alerts is not None:
            logger.info("Alerts: %s.", self.alerts.summary())
        summary = getattr(self.feed, "summary", None)
        if summary is not None:
            logger.info("Feeds: %s.", summary())
