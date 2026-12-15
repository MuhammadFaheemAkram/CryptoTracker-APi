"""
The leader's engine (app/ingester/engine.py) and the whole ingester process
(app/ingester/__main__.py), against the real test PostgreSQL and Redis.
"""

import asyncio
import json
from collections.abc import AsyncIterator
from datetime import timedelta
from decimal import Decimal

import pytest
from sqlalchemy import select, text, update

import app.ingester.engine as engine_module
from app.core.config import settings
from app.core.redis_client import make_redis
from app.ingester.__main__ import run_ingester
from app.ingester.engine import MarketEngine
from app.ingester.feeds import build_feed
from app.ingester.leader import LeadershipLost
from app.market.snapshot import BATCH_CHANNEL, TERM_KEY, FencedError, read_snapshot, write_batch
from app.market.state import LiveQuote
from app.market.ticks import Tick
from app.models import LatestQuote
from tests.conftest import FROZEN_NOW, TestSessionLocal, kill_backend_of


class ScriptedFeed:
    """A feed that sends the given ticks, then stays quiet forever (as a real one would)."""

    name = "scripted"

    def __init__(self, ticks: list[Tick]):
        self._ticks = ticks

    async def ticks(self) -> AsyncIterator[Tick]:
        for tick in self._ticks:
            yield tick
        await asyncio.Event().wait()


def tick(coin_id: str, price: str, seconds: float = 1) -> Tick:
    return Tick(coin_id, Decimal(price), FROZEN_NOW + timedelta(seconds=seconds), "simulated", None)


async def saved_quotes() -> dict[str, LatestQuote]:
    async with TestSessionLocal() as session:
        rows = await session.scalars(select(LatestQuote))
        result = {}
        for row in rows:
            result[row.coin_id] = row
        return result


@pytest.fixture
async def leader(make_lock, market):
    """The test database's ingester lock, held, over the seeded market."""
    lock = make_lock()
    await lock.acquire()
    return lock


def make_engine(lock, redis, ticks: list[Tick] | None = None) -> MarketEngine:
    def factory(catalogue, state):
        if ticks is None:
            return build_feed(catalogue, state)
        return ScriptedFeed(ticks)

    return MarketEngine(lock, redis, factory, publish_interval_seconds=0.05, persist_interval_seconds=0.1, check_interval_seconds=0.05)


# --- Starting to lead -------------------------------------------------------------


async def test_a_new_leader_starts_from_postgresql_and_publishes_the_whole_market(leader, redis):
    engine = make_engine(leader, redis)
    state = await engine.start()
    assert len(state.quotes) == 32
    assert state.quotes["bitcoin"].price == Decimal("67240.5")
    assert state.last_seq == 0
    result = await engine.publish()
    assert (result.seq, result.snapshot_was_missing) == (1, True)
    snapshot = await read_snapshot(redis)
    assert len(snapshot.quotes) == 32  # complete after the first batch
    assert int(await redis.get(TERM_KEY)) == leader.term


async def test_a_new_leader_prefers_redis_when_it_is_fresher(leader, redis):
    """The old leader published every 250 ms but saved every 5 s: Redis is up to 5 s ahead."""
    newer = LiveQuote("bitcoin", Decimal("70000"), 6.6, "simulated", FROZEN_NOW, FROZEN_NOW)
    await write_batch(redis, term=1, seq_floor=40, now=FROZEN_NOW, quotes=[newer])
    state = await make_engine(leader, redis).start()
    assert state.quotes["bitcoin"].price == Decimal("70000")
    assert state.quotes["ethereum"].price == Decimal("3512.18")  # not in Redis: from PostgreSQL
    assert state.last_seq == 40


async def test_an_older_redis_snapshot_is_ignored(leader, redis):
    async with TestSessionLocal() as session:
        await session.execute(update(LatestQuote).values(seq=50))
        await session.commit()
    stale = LiveQuote("bitcoin", Decimal("1"), 0.0, "simulated", FROZEN_NOW, FROZEN_NOW)
    await write_batch(redis, term=1, seq_floor=10, now=FROZEN_NOW, quotes=[stale])
    engine = make_engine(leader, redis)
    state = await engine.start()
    assert state.quotes["bitcoin"].price == Decimal("67240.5")
    assert state.last_seq == 50
    assert (await engine.publish()).seq == 51  # the floor beats Redis's INCR (which would say 11)


# --- Leading ----------------------------------------------------------------------


async def test_only_what_moved_is_published_each_coin_once_with_its_latest_price(leader, redis):
    engine = make_engine(leader, redis)
    state = await engine.start()
    await engine.publish()
    listener = redis.pubsub()
    await listener.subscribe(BATCH_CHANNEL)
    await listener.get_message(timeout=1)

    for price, seconds in [("67300", 1), ("67350", 2), ("67400", 3)]:
        state.apply(tick("bitcoin", price, seconds), FROZEN_NOW)
    state.apply(tick("tether", "1.0003", 2), FROZEN_NOW)
    result = await engine.publish()

    message = await listener.get_message(timeout=1)
    batch = json.loads(message["data"])
    assert batch["seq"] == result.seq == 2
    assert [(entry["coinId"], entry["price"]) for entry in batch["quotes"]] == [("bitcoin", "67400"), ("tether", "1.0003")]
    await listener.aclose()


async def test_quiet_market_sends_only_a_heartbeat(leader, redis):
    engine = make_engine(leader, redis)
    await engine.start()
    await engine.publish()
    result = await engine.publish()
    assert (result.published, result.seq) == (False, 1)


async def test_saving_writes_only_moved_coins_with_the_seq_and_never_goes_back_in_time(leader, redis):
    engine = make_engine(leader, redis)
    state = await engine.start()
    await engine.publish()
    assert await engine.persist() == 32  # everything is new to this leader
    state.apply(tick("bitcoin", "68000", 5), FROZEN_NOW + timedelta(seconds=5.002))
    await engine.publish()
    assert await engine.persist() == 1

    rows = await saved_quotes()
    assert rows["bitcoin"].price == Decimal("68000")
    assert rows["bitcoin"].seq == 2
    assert rows["bitcoin"].received_at - rows["bitcoin"].quoted_at == timedelta(milliseconds=2)
    assert rows["bitcoin"].source == "simulated"

    # A write carrying an OLDER quote (a slow write, a zombie) changes nothing.
    async with TestSessionLocal() as session:
        await session.execute(update(LatestQuote).where(LatestQuote.coin_id == "bitcoin").values(quoted_at=FROZEN_NOW + timedelta(hours=1)))
        await session.commit()
    # (A small move: since Phase 3 a 68000 -> 1 tick would be held as a jump
    # and never reach the save, so this check would test nothing.)
    assert state.apply(tick("bitcoin", "68010", 6), FROZEN_NOW)
    assert await engine.persist() == 1  # the write was sent...
    assert (await saved_quotes())["bitcoin"].price == Decimal("68000")  # ...and changed nothing


async def test_a_saved_pretend_price_is_replaced_by_an_older_real_one(leader, redis):
    """PostgreSQL keeps the same rule as MarketState: real beats pretend, whatever the times."""
    engine = make_engine(leader, redis)
    state = await engine.start()
    await engine.publish()
    await engine.persist()
    async with TestSessionLocal() as session:  # the saved row: simulated, dated in an hour
        await session.execute(update(LatestQuote).where(LatestQuote.coin_id == "bitcoin").values(quoted_at=FROZEN_NOW + timedelta(hours=1)))
        await session.commit()
    real = Tick("bitcoin", Decimal("68010"), FROZEN_NOW + timedelta(seconds=6), "coinbase", None)
    assert state.apply(real, FROZEN_NOW + timedelta(seconds=6))
    await engine.persist()
    saved = (await saved_quotes())["bitcoin"]
    assert (saved.price, saved.source) == (Decimal("68010"), "coinbase")


async def test_a_newer_leader_in_redis_fences_this_one(leader, redis):
    engine = make_engine(leader, redis)
    state = await engine.start()
    await engine.publish()
    await redis.set(TERM_KEY, leader.term + 1)
    state.apply(tick("bitcoin", "1", 1), FROZEN_NOW)
    with pytest.raises(FencedError):
        await engine.publish()
    assert (await read_snapshot(redis)).quotes["bitcoin"]["price"] == "67240.5"


async def test_when_redis_loses_the_snapshot_the_next_batches_rebuild_it(leader, redis):
    engine = make_engine(leader, redis)
    state = await engine.start()
    await engine.publish()
    await redis.flushdb()
    state.apply(tick("bitcoin", "68000", 1), FROZEN_NOW)
    first = await engine.publish()
    assert first.snapshot_was_missing
    assert first.seq == 2  # the floor: not 1 again
    assert len((await read_snapshot(redis)).quotes) == 1
    await engine.publish()
    assert len((await read_snapshot(redis)).quotes) == 32


async def test_with_redis_down_prices_keep_moving_and_are_saved(leader):
    down = make_redis(url="redis://127.0.0.1:1/3")
    engine = make_engine(leader, down)
    state = await engine.start()
    state.apply(tick("bitcoin", "69000", 1), FROZEN_NOW)
    assert await engine.publish() is None
    assert state.pending_counts()[0] == 32  # still waiting for Redis
    await engine.persist()
    assert (await saved_quotes())["bitcoin"].price == Decimal("69000")
    await down.aclose()


async def test_a_leader_whose_connection_died_cannot_save(leader, redis):
    engine = make_engine(leader, redis)
    state = await engine.start()
    await kill_backend_of(leader)
    state.apply(tick("bitcoin", "1", 1), FROZEN_NOW)
    with pytest.raises(LeadershipLost):
        await engine.persist()
    assert state.pending_counts()[1] == 32  # marks kept (for the record; this leader is done)
    assert (await saved_quotes())["bitcoin"].price == Decimal("67240.5")


# --- Running ----------------------------------------------------------------------


async def test_run_moves_the_market_and_a_graceful_stop_hands_over_the_exact_last_prices(leader, redis, monkeypatch):
    monkeypatch.setattr(settings, "sim_step_ms", 20)
    monkeypatch.setattr(settings, "sim_seed", 11)
    engine = make_engine(leader, redis)
    stop = asyncio.Event()
    running = asyncio.create_task(engine.run(stop))
    await asyncio.sleep(0.4)
    stop.set()
    await asyncio.wait_for(running, 2)

    snapshot = await read_snapshot(redis)
    rows = await saved_quotes()
    assert snapshot.seq >= 5
    assert snapshot.quotes["bitcoin"]["price"] != "67240.5"  # it moved
    for coin_id, row in rows.items():
        assert snapshot.quotes[coin_id]["price"] == format(row.price.normalize(), "f")  # PostgreSQL == Redis
        assert row.seq == snapshot.seq


async def test_run_stops_leading_when_the_lock_is_lost(leader, redis):
    engine = make_engine(leader, redis, ticks=[])
    running = asyncio.create_task(engine.run(asyncio.Event()))
    await asyncio.sleep(0.1)
    await kill_backend_of(leader)
    with pytest.raises(LeadershipLost):
        await asyncio.wait_for(running, 1)  # the watchdog checks every 50 ms


async def test_two_ingesters_one_market_and_a_takeover_that_continues_it(market, redis, monkeypatch):
    """The real process loop, twice: A leads; A stops; B continues from A's last batch."""
    monkeypatch.setattr(settings, "sim_step_ms", 20)
    monkeypatch.setattr(settings, "publish_interval_ms", 50)
    monkeypatch.setattr(settings, "persist_interval_seconds", 0.2)
    monkeypatch.setattr(settings, "lock_wait_seconds", 0.2)
    monkeypatch.setattr(settings, "lock_check_seconds", 0.1)

    listener = redis.pubsub()
    await listener.subscribe(BATCH_CHANNEL)
    await listener.get_message(timeout=1)

    stop_a = asyncio.Event()
    stop_b = asyncio.Event()
    a = asyncio.create_task(run_ingester(stop_a, settings.test_database_url))
    b = None
    try:
        await asyncio.sleep(0.3)
        b = asyncio.create_task(run_ingester(stop_b, settings.test_database_url))
        await asyncio.sleep(0.3)
        term_a = int(await redis.get(TERM_KEY))
        stop_a.set()
        await asyncio.wait_for(a, 3)
        await asyncio.sleep(0.4)
        term_b = int(await redis.get(TERM_KEY))
        stop_b.set()
        await asyncio.wait_for(b, 3)
    finally:
        # Never leave an ingester running into the next test, pass or fail.
        stop_a.set()
        stop_b.set()
        for task in [a, b]:
            if task is not None and not task.done():
                task.cancel()
        await asyncio.gather(*[task for task in [a, b] if task is not None], return_exceptions=True)

    sequence = []
    while True:
        message = await listener.get_message(timeout=0.1)
        if message is None:
            break
        sequence.append(json.loads(message["data"])["seq"])
    await listener.aclose()
    assert term_b > term_a
    assert sequence == sorted(sequence)  # never backwards, across the takeover
    assert len(set(sequence)) == len(sequence)  # never repeated
    async with TestSessionLocal() as session:
        sessions = await session.execute(text("SELECT count(*) FROM pg_stat_activity WHERE application_name = 'cryptotracker-ingester'"))
        assert sessions.scalar_one() == 0  # both let go of their connections


async def test_a_graceful_stop_during_a_save_lets_it_finish(leader, redis, monkeypatch):
    """
    Found by a flaky run: stopping used to CANCEL the save loop in the middle
    of its INSERT, which leaves the connection unusable (PendingRollbackError),
    so the final save failed and the exception escaped. Here every save
    spends 200 ms inside PostgreSQL, and the stop lands in the middle of one.
    """
    real_save = engine_module.save_quotes
    saves_started = asyncio.Event()

    async def slow_save(lock, quotes, seq):
        saves_started.set()
        await lock.execute(text("SELECT pg_sleep(0.2)"))
        await real_save(lock, quotes, seq)

    monkeypatch.setattr(engine_module, "save_quotes", slow_save)
    engine = make_engine(leader, redis, ticks=[tick("bitcoin", "68500", 1)])
    stop = asyncio.Event()
    running = asyncio.create_task(engine.run(stop))
    await asyncio.wait_for(saves_started.wait(), 2)
    await asyncio.sleep(0.05)  # inside pg_sleep now
    stop.set()
    await asyncio.wait_for(running, 3)  # no exception
    assert (await saved_quotes())["bitcoin"].price == Decimal("68500")
