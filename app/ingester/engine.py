"""
THE MARKET ENGINE: what the leader does while it leads.

    start()                 load the catalogue + the freshest prices we have
                            (Redis's snapshot if it's newer than quotes_latest)
    run(stop) = four tasks on one event loop:

      consume    async for tick in feed.ticks(): state.apply(tick)
      publish    every 250 ms: what moved -> Redis (snapshot + batch channel)
      persist    every 5 s:    what moved -> quotes_latest
      watch      every 1 s:    is the advisory lock still ours?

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
from datetime import datetime
from decimal import Decimal

from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.core import clock
from app.ingester.leader import LeaderLock
from app.ingester.quote_store import CatalogueCoin, load_catalogue, load_quotes, save_quotes
from app.market.snapshot import WriteResult, read_snapshot, write_batch
from app.market.state import LiveQuote, MarketState
from app.market.ticks import MarketFeed

logger = logging.getLogger(__name__)

SUMMARY_EVERY_SECONDS = 60.0

FeedFactory = Callable[[list[CatalogueCoin], MarketState], MarketFeed]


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
    ):
        self.lock = lock
        self.redis = redis
        self.feed_factory = feed_factory
        self.publish_interval_seconds = publish_interval_seconds
        self.persist_interval_seconds = persist_interval_seconds
        self.check_interval_seconds = check_interval_seconds
        self._now = now
        self.state: MarketState | None = None
        self.catalogue: list[CatalogueCoin] = []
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
        self.state = MarketState(known_coins=known, quotes=followed, last_seq=last_seq)
        self.state.mark_all_for_publish()
        self.state.mark_all_for_persist()
        return self.state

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
        if result.snapshot_was_missing and len(batch) < len(self.state.quotes):
            # Redis had lost the hash: only this batch's coins are in it now.
            logger.warning("Redis's market snapshot was missing: sending every coin again.")
            self.state.mark_all_for_publish()
        return result

    async def persist(self) -> int:
        """The coins that moved since the last save -> quotes_latest. Raises LeadershipLost."""
        assert self.state is not None
        batch = self.state.take_persist_batch()
        if len(batch) == 0:
            return 0
        try:
            await save_quotes(self.lock, batch, self.state.last_seq)
        except BaseException:
            self.state.return_persist_batch(batch)
            raise
        return len(batch)

    async def run(self, stop: asyncio.Event) -> None:
        """Lead until `stop` is set (graceful) or leadership is lost (raises)."""
        state = await self.start()
        feed = self.feed_factory(self.catalogue, state)
        logger.info(
            "Leading as term %s: %s coins, feed '%s', starting after seq %s.",
            self.term, len(state.quotes), feed.name, state.last_seq,
        )
        await self.publish()  # the complete snapshot, at once

        # The feed can be cancelled at any moment (it only touches memory).
        # The three loops CAN'T: cancelling one in the middle of its INSERT
        # leaves the leader's connection in an unknown state, and SQLAlchemy
        # refuses to use it again (PendingRollbackError), so the final save
        # of a graceful stop would fail. They check `stop` BETWEEN writes.
        consume = asyncio.create_task(self._consume(feed), name="consume")
        loops = [
            asyncio.create_task(self._every(self.publish_interval_seconds, self._publish_and_report, stop), name="publish"),
            asyncio.create_task(self._every(self.persist_interval_seconds, self.persist, stop), name="persist"),
            asyncio.create_task(self._every(self.check_interval_seconds, self.lock.check, stop), name="watch"),
        ]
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

        # Hand over the exact last prices.
        await self.publish()
        await self.persist()
        logger.info("Stopped leading (term %s) after seq %s.", self.term, state.last_seq)

    async def _consume(self, feed: MarketFeed) -> None:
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
            "Market (term %s): seq %s, %s batches, %s moves applied, %s unchanged, ignored: %s unknown / %s bad price / %s out of order.",
            self.term, state.last_seq, self.batches_published, state.applied, state.unchanged,
            state.ignored_unknown, state.ignored_bad_price, state.ignored_old,
        )
