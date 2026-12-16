"""
Phase 7B's measurements: the push outbox and the path from a price to FCM.

    .venv/bin/python -m scripts.measure_push [--history 1000000] [--firings 30]

Uses the TEST database (rebuilt by every test run anyway) and Redis database 4.
FCM is a stand-in that answers at once (TimedSender): what's measured is OUR
part. FCM's own round trip is measured by the live check with a real key.

    OUTBOX     the worker's statements next to 1,000,000 notifications of
               history: the sweep that finds nothing (every 5 s, forever), the
               same without the partial index, claiming, recording, a whole
               delivery of 2,000 notifications to 2,000 people
    LATENCY    a running leader + a real arq worker in this process: from the
               price arriving to FCM being called, with arq's default poll
               (0.5 s) and ours (0.1 s)
"""

import argparse
import asyncio
import statistics
import time
import uuid
from collections.abc import AsyncIterator
from datetime import timedelta
from decimal import Decimal

from arq.connections import ArqRedis, RedisSettings
from arq.worker import Worker, func
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker

import app.worker as worker_module
from app.core import clock
from app.core.config import settings
from app.core.database import create_db_engine
from app.core.push import PushResult
from app.core.redis_client import make_redis
from app.ingester.alerts import AlertWatcher
from app.ingester.announcer import PUSH_JOB, AlertAnnouncer
from app.ingester.engine import MarketEngine
from app.ingester.leader import LeaderLock
from app.market.ticks import Tick
from app.models import Base
from app.services.market_seed import seed_market
from app.services.push_delivery import claim_by_ids, claim_due, deliver

REDIS_URL = "redis://localhost:6379/4"
PEOPLE = 2_000


def ms(samples: list[float]) -> str:
    ordered = sorted(samples)
    p99 = ordered[min(len(ordered) - 1, int(len(ordered) * 0.99))]
    return f"p50 {statistics.median(ordered) * 1000:.2f} ms, p99 {p99 * 1000:.2f} ms"


class TimedSender:
    """FCM answering at once; remembers when it was called."""

    def __init__(self):
        self.calls: list[float] = []
        self.messages = 0

    async def send(self, messages):
        self.calls.append(time.perf_counter())
        self.messages = self.messages + len(messages)
        results = []
        for message in messages:
            results.append(PushResult(token=message.token, ok=True))
        return results


FILL_USERS = """
INSERT INTO users (id, email, name, hashed_password)
SELECT gen_random_uuid(), 'user' || n || '@example.com', 'User ' || n, 'x'
FROM generate_series(1, :count) AS n
"""
# Every person a phone; every third a tablet too.
FILL_DEVICES = """
INSERT INTO devices (installation_id, user_id, platform, push_token, created_at, updated_at, last_seen_at)
SELECT gen_random_uuid(), u.id, 'ANDROID', 'token-' || replace(gen_random_uuid()::text, '-', ''), now(), now(), now()
FROM (SELECT id, row_number() OVER () AS i FROM users) AS u
CROSS JOIN generate_series(1, 2) AS k
WHERE k = 1 OR u.i % 3 = 0
"""
FILL_HISTORY = """
INSERT INTO notifications (id, user_id, alert_id, coin_id, kind, title, body, data, quoted_at, created_at,
                           push_state, push_attempts, push_next_at, pushed_at, push_note)
SELECT gen_random_uuid(), u.id, NULL, 'bitcoin', 'PRICE_ALERT', 'Bitcoin above $65,000',
       'BTC is at $65,120.40 (+3.12% in 24 h).', '{"coinId": "bitcoin"}'::jsonb,
       now() - (n || ' seconds')::interval, now() - (n || ' seconds')::interval,
       'SENT', 1, NULL, now() - (n || ' seconds')::interval, '1 of 1 devices'
FROM generate_series(1, :count) AS n
JOIN (SELECT id, row_number() OVER () - 1 AS j FROM users) AS u ON u.j = n % :people
"""
# Fresh PENDING rows, as the firing statement writes them, one per person (the first `count` people).
ADD_PENDING = """
INSERT INTO notifications (id, user_id, alert_id, coin_id, kind, title, body, data, quoted_at, created_at,
                           push_state, push_attempts, push_next_at)
SELECT gen_random_uuid(), u.id, NULL, 'bitcoin', 'PRICE_ALERT', 'Bitcoin above $65,000',
       'BTC is at $65,120.40 (+3.12% in 24 h).', '{"coinId": "bitcoin"}'::jsonb,
       :now, :now, 'PENDING', 0, :due
FROM (SELECT id FROM users ORDER BY id LIMIT :count) AS u
RETURNING id
"""


async def add_pending(sessions, count: int, due_in_seconds: float = 5) -> list[uuid.UUID]:
    now = clock.utc_now()
    async with sessions() as db:
        rows = (await db.execute(text(ADD_PENDING), {"count": count, "now": now, "due": now + timedelta(seconds=due_in_seconds)})).all()
        await db.commit()
    return [row.id for row in rows]


async def measure_outbox(sessions, history: int) -> None:
    print(f"\nOUTBOX ({history:,} notifications of history, {PEOPLE:,} people with 1-2 devices)")
    async with sessions() as db:
        started = time.perf_counter()
        await db.execute(text(FILL_USERS), {"count": PEOPLE})
        await db.execute(text(FILL_DEVICES))
        await db.execute(text(FILL_HISTORY), {"count": history, "people": PEOPLE})
        await db.commit()
        await db.execute(text("ANALYZE"))
        await db.commit()
        size = (await db.execute(text(
            "SELECT pg_size_pretty(pg_table_size('notifications')), "
            "pg_size_pretty(pg_relation_size('ix_notifications_push_due'))"
        ))).one()
        devices = await db.scalar(text("SELECT count(*) FROM devices"))
        print(f"  filled in {time.perf_counter() - started:.1f} s: notifications {size[0]}, the push index {size[1]}; {devices:,} devices")

    async def sweep_samples(rounds: int) -> list[float]:
        samples = []
        for _ in range(rounds):
            async with sessions() as db:
                t0 = time.perf_counter()
                claimed, _, _ = await claim_due(db, clock.utc_now())
                samples.append(time.perf_counter() - t0)
                assert claimed == []
        return samples

    print(f"  the sweep, nothing due (every 5 s, forever): {ms(await sweep_samples(200))}")
    async with sessions() as db:
        await db.execute(text("DROP INDEX ix_notifications_push_due"))
        await db.commit()
    print(f"  ... without the partial index (the history scanned): {ms(await sweep_samples(10))}")
    async with sessions() as db:
        await db.execute(text(
            "CREATE INDEX ix_notifications_push_due ON notifications (push_next_at) "
            "WHERE push_state IN ('PENDING', 'SENDING')"
        ))
        await db.commit()

    sender = TimedSender()
    for size in (1, 100, 2_000):
        claims = []
        delivers = []
        for _ in range(3 if size == 2_000 else 10):
            ids = await add_pending(sessions, size)
            async with sessions() as db:
                t0 = time.perf_counter()
                claimed = await claim_by_ids(db, ids, clock.utc_now())
                t1 = time.perf_counter()
                report = await deliver(db, sender, claimed)
                t2 = time.perf_counter()
            assert report.sent == size, report
            claims.append(t1 - t0)
            delivers.append(t2 - t1)
        print(f"  {size:>5,} notifications: claim {ms(claims)}; deliver (tokens, build, FCM, record) {ms(delivers)}")
    per = statistics.median(delivers) / 2_000 * 1e6
    print(f"  -> our cost per notification in a 2,000 delivery: {per:.0f} µs ({report.pushes:,} pushes for {report.notifications:,})")

    ids = await add_pending(sessions, 2_000, due_in_seconds=0)
    async with sessions() as db:
        t0 = time.perf_counter()
        claimed, _, _ = await claim_due(db, clock.utc_now())
        swept = time.perf_counter() - t0
        await deliver(db, sender, claimed)
    print(f"  the sweep taking {len(claimed):,} rows nobody announced: {swept * 1000:.1f} ms")


class CrossingFeed:
    """
    Bitcoin swings 99 -> 101 every 600 ms: the repeating "above 100.5" fires,
    and re-arms at 99. 300 ms per step: longer than the 250 ms flush, so the
    re-arm is committed before the next 101 (faster, some crossings don't fire).
    """

    name = "crossings"

    def __init__(self, swings: int, sent: dict):
        self.swings = swings
        self.sent = sent

    async def ticks(self) -> AsyncIterator[Tick]:
        start = clock.utc_now()
        step = 0
        for swing in range(self.swings):
            for price in ("99", "101"):
                step = step + 1
                await asyncio.sleep(0.3)
                if price == "101":
                    self.sent[swing] = time.perf_counter()
                yield Tick("bitcoin", Decimal(price), start + timedelta(milliseconds=step), "coinbase")
        await asyncio.Event().wait()


async def measure_latency(sessions, firings: int, poll_delay: float) -> list[float]:
    async with sessions() as db:
        await db.execute(text("TRUNCATE price_alerts, notifications"))
        user_id = await db.scalar(text("SELECT user_id FROM devices LIMIT 1"))
        await db.execute(text(
            "INSERT INTO price_alerts (id, user_id, coin_id, kind, target_price, currency, repeat, status, armed, "
            "version, trigger_count, created_at, updated_at) "
            "VALUES (gen_random_uuid(), :u, 'bitcoin', 'PRICE_ABOVE', 100.5, 'USD', true, 'ACTIVE', true, 1, 0, now(), now())"
        ), {"u": user_id})
        await db.commit()

    redis = make_redis(url=REDIS_URL)
    queue = ArqRedis.from_url(REDIS_URL)
    await redis.flushdb()
    sender = TimedSender()
    worker = Worker(
        functions=[func(worker_module.push_alerts_job, name=PUSH_JOB)],
        redis_settings=RedisSettings.from_dsn(REDIS_URL),
        poll_delay=poll_delay, ctx={"push": sender}, handle_signals=False,
    )
    working = asyncio.create_task(worker.async_run())

    lock = LeaderLock(settings.test_database_url, wait_seconds=1.0)
    await lock.acquire()
    sent: dict[int, float] = {}
    watcher = AlertWatcher(lock, now=clock.utc_now, announcer=AlertAnnouncer(redis, queue))
    engine = MarketEngine(lock, redis, lambda c, s: CrossingFeed(firings, sent), 0.25, 5.0, 1.0,
                          alerts=watcher, alert_interval_seconds=settings.alert_interval_ms / 1000)
    stop = asyncio.Event()
    running = asyncio.create_task(engine.run(stop))
    delays = []
    seen = 0
    for _ in range(firings * 20):
        await asyncio.sleep(0.05)
        while seen < len(sender.calls):
            # The crossing that fired is the latest one sent before this call.
            called = sender.calls[seen]
            before = [moment for moment in sent.values() if moment <= called]
            if before:
                delays.append(called - max(before))
            seen = seen + 1
        if len(delays) >= firings:
            break
    stop.set()
    await asyncio.wait_for(running, 10)
    await lock.close()
    await worker.close()
    working.cancel()
    await asyncio.gather(working, return_exceptions=True)
    await queue.aclose()
    await redis.aclose()
    return delays


async def main(history: int, firings: int) -> None:
    settings.redis_url = REDIS_URL
    engine = create_db_engine(settings.test_database_url)
    sessions = async_sessionmaker(bind=engine, expire_on_commit=False)
    worker_module.SessionLocal = sessions  # the jobs read the test database
    print("Building the tables ...", flush=True)
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.drop_all)
        await connection.run_sync(Base.metadata.create_all)
    async with sessions() as db:
        await seed_market(db)
        await db.commit()
    await measure_outbox(sessions, history)

    print(f"\nLATENCY (a running leader + a real arq worker: price arrives -> FCM called, {firings} firings)")
    for poll_delay in (0.5, 0.1):
        delays = await measure_latency(sessions, firings, poll_delay)
        label = "arq's default" if poll_delay == 0.5 else "ours"
        print(f"  poll every {poll_delay} s ({label}): {len(delays)} pushes, {ms(delays)}")
    await engine.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--history", type=int, default=1_000_000)
    parser.add_argument("--firings", type=int, default=30)
    arguments = parser.parse_args()
    asyncio.run(main(arguments.history, arguments.firings))
