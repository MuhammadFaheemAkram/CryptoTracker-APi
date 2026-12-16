"""
Phase 7A's measurements: 100,000 alerts.

    .venv/bin/python -m scripts.measure_alerts [--alerts 100000] [--ticks 200000]

Uses the TEST database (rebuilt by every test run anyway) and Redis database 4.

    BOOK       the in-memory index alone: build time, memory, the cost of one
               price (nothing fires: the usual case), a crash that fires thousands
    DATABASE   the leader's statements on 100,000 rows: the full load, the
               every-second sync, firing 1 / 100 / 2,000 alerts in one statement
    LATENCY    a running leader: from the price arriving to the notification
               committed, p50 / p99 (the flush runs every 250 ms)
"""

import argparse
import asyncio
import random
import statistics
import time
import tracemalloc
import uuid
from collections.abc import AsyncIterator
from datetime import timedelta
from decimal import Decimal

from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core import clock
from app.core.config import settings
from app.core.database import create_db_engine
from app.core.redis_client import make_redis
from app.domain.alert_book import AlertBook, Firing, WatchedAlert
from app.domain.alert_messages import alert_message
from app.ingester.alert_store import LOAD_PAGE_SIZE, FireRequest, fire, load_alert_pages, load_alerts, load_changed_alerts, rearm
from app.ingester.alerts import AlertWatcher
from app.ingester.engine import MarketEngine
from app.ingester.leader import LeaderLock
from app.market.ticks import Tick
from app.models import Base
from app.services.market_seed import seed_market

REDIS_URL = "redis://localhost:6379/4"
RATES = {"USD": Decimal(1), "EUR": Decimal("0.92"), "GBP": Decimal("0.79"), "JPY": Decimal("152.3")}
CURRENCY_MIX = ["USD"] * 12 + ["EUR"] * 5 + ["GBP"] * 2 + ["JPY"]


def ms(samples: list[float]) -> str:
    ordered = sorted(samples)
    p99 = ordered[min(len(ordered) - 1, int(len(ordered) * 0.99))]
    return f"p50 {statistics.median(ordered) * 1000:.2f} ms, p99 {p99 * 1000:.2f} ms"


def us(samples: list[float]) -> str:
    ordered = sorted(samples)
    p99 = ordered[min(len(ordered) - 1, int(len(ordered) * 0.99))]
    return f"p50 {statistics.median(ordered) * 1e6:.1f} µs, p99 {p99 * 1e6:.1f} µs, mean {statistics.fmean(ordered) * 1e6:.1f} µs"


def random_alert(rng: random.Random, coin_id: str, base: Decimal) -> WatchedAlert:
    kind = rng.choice(["PRICE_ABOVE", "PRICE_ABOVE", "PRICE_BELOW", "PRICE_BELOW", "CHANGE_UP", "CHANGE_DOWN"])
    if kind.startswith("PRICE"):
        currency = rng.choice(CURRENCY_MIX)
        sign = 1 if kind == "PRICE_ABOVE" else -1
        target = (base * RATES[currency] * Decimal(1 + sign * rng.uniform(0.02, 0.4))).quantize(Decimal("0.01"))
    else:
        currency = None
        target = Decimal(rng.randint(3, 30))
    return WatchedAlert(
        uuid.uuid4(), 1, uuid.uuid4(), coin_id, kind, target, currency, rng.random() < 0.3, "ACTIVE", True,
        coin_id.title(), coin_id[:3].upper(),
    )


def measure_book(count: int, ticks: int) -> None:
    print(f"\nBOOK ({count:,} alerts over 32 coins, in memory)")
    rng = random.Random(7)
    coins = []
    for index in range(32):
        coins.append((f"coin-{index}", Decimal(rng.choice([0.08, 1.2, 25, 140, 3200, 67000]))))
    alerts = []
    for index in range(count):
        coin_id, base = coins[index % 32]
        alerts.append(random_alert(rng, coin_id, base))

    tracemalloc.start()
    started = time.perf_counter()
    book = AlertBook()
    for alert in alerts:
        book.put(alert)
    built = time.perf_counter() - started
    memory, _peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    print(f"  built in {built * 1000:.0f} ms; {memory / 1024 / 1024:.1f} MB (the book, not counting the alert objects' source list)")

    # A calm market: every tick moves one coin by up to ±0.05 %.
    prices = {}
    for coin_id, base in coins:
        prices[coin_id] = base
    samples = []
    fired = 0
    for _ in range(ticks):
        coin_id, _base = coins[rng.randrange(32)]
        price = prices[coin_id] * Decimal(1 + rng.uniform(-0.0005, 0.0005))
        prices[coin_id] = price
        pct = Decimal(f"{rng.uniform(-2, 2):.2f}")
        t0 = time.perf_counter()
        crossings = book.check(coin_id, price, pct, RATES)
        samples.append(time.perf_counter() - t0)
        fired = fired + len(crossings.fired)
    print(f"  one price, calm market ({ticks:,} prices): {us(samples)}; {fired} fired")
    per_second = 1 / statistics.fmean(samples)
    print(f"  -> one core checks about {per_second:,.0f} prices per second against {count:,} alerts")

    # Brute force for comparison: look at every alert of the coin.
    coin_alerts = [a for a in alerts if a.coin_id == coins[0][0]]
    t0 = time.perf_counter()
    for _ in range(200):
        value = prices[coins[0][0]]
        hits = 0
        for alert in coin_alerts:
            if alert.kind == "PRICE_ABOVE" and value * RATES[alert.currency] >= alert.target:
                hits = hits + 1
    brute = (time.perf_counter() - t0) / 200
    print(f"  the same price by looping over the coin's {len(coin_alerts):,} alerts: {brute * 1e6:.0f} µs")

    # A crash: one coin -25 % in one price, -20 % in 24 h.
    coin_id, _base = coins[5]
    t0 = time.perf_counter()
    crossings = book.check(coin_id, prices[coin_id] * Decimal("0.75"), Decimal("-20"), RATES)
    crash = time.perf_counter() - t0
    print(f"  a crash (one coin -25 %): {len(crossings.fired):,} alerts fire, found in {crash * 1000:.2f} ms")


FILL_USERS = """
INSERT INTO users (id, email, name, hashed_password)
SELECT gen_random_uuid(), 'user' || n || '@example.com', 'User ' || n, 'x'
FROM generate_series(1, :count) AS n
"""

FILL_ALERTS = """
INSERT INTO price_alerts (id, user_id, coin_id, kind, target_price, currency, target_pct, repeat, status, armed,
                          version, trigger_count, created_at, updated_at)
SELECT gen_random_uuid(), u.id, c.id,
       CASE WHEN n % 3 = 2 THEN 'CHANGE_UP' WHEN n % 2 = 0 THEN 'PRICE_ABOVE' ELSE 'PRICE_BELOW' END,
       CASE WHEN n % 3 = 2 THEN NULL ELSE 100 + n % 1000 END,
       CASE WHEN n % 3 = 2 THEN NULL WHEN n % 4 = 0 THEN 'EUR' ELSE 'USD' END,
       CASE WHEN n % 3 = 2 THEN 5 + n % 20 ELSE NULL END,
       n % 5 = 0, 'ACTIVE', true, 1, 0,
       now() - interval '1 hour', now() - interval '1 hour'
FROM (SELECT id, row_number() OVER () AS i FROM users) AS u
CROSS JOIN generate_series(0, :per_user - 1) AS k
CROSS JOIN LATERAL (SELECT (u.i * :per_user + k) AS n) AS numbered
JOIN (SELECT id, row_number() OVER (ORDER BY id) - 1 AS j FROM coins) AS c ON c.j = numbered.n % 32
"""


async def measure_database(count: int, sessions) -> None:
    per_user = 50
    users = count // per_user
    print(f"\nDATABASE ({users:,} people × {per_user} alerts = {count:,} rows)")
    async with sessions() as db:
        started = time.perf_counter()
        await db.execute(text(FILL_USERS), {"count": users})
        await db.execute(text(FILL_ALERTS), {"per_user": per_user})
        await db.commit()
        # ANALYZE commits like any statement: without the commit its
        # statistics roll back and the planner thinks the table is empty.
        await db.execute(text("ANALYZE"))
        await db.commit()
        print(f"  filled in {time.perf_counter() - started:.1f} s")
        size = (await db.execute(text(
            "SELECT pg_size_pretty(pg_table_size('price_alerts')), pg_size_pretty(pg_indexes_size('price_alerts'))"
        ))).one()
        print(f"  on disk: price_alerts {size[0]}, its indexes {size[1]}")
    lock = LeaderLock(settings.test_database_url, wait_seconds=1.0)
    await lock.acquire()
    try:
        samples = []
        for _ in range(5):
            t0 = time.perf_counter()
            alerts = await load_alerts(lock)
            samples.append(time.perf_counter() - t0)
        print(f"  full load ({len(alerts):,} alerts, a new leader / every 10 min): {ms(samples)}")
        pages = []
        for _ in range(3):
            async for _page in _timed_pages(lock, pages):
                pass
        print(f"  ... in pages of {LOAD_PAGE_SIZE:,} (what the leader does): each page {ms(pages)}")
        t0 = time.perf_counter()
        book = AlertBook()
        for alert in alerts:
            book.put(alert)
        print(f"  ... into the book: {(time.perf_counter() - t0) * 1000:.0f} ms")

        since = clock.utc_now() - timedelta(seconds=10)
        samples = []
        for _ in range(200):
            t0 = time.perf_counter()
            await load_changed_alerts(lock, since)
            samples.append(time.perf_counter() - t0)
        print(f"  the every-second sync, nothing changed: {ms(samples)}")
        async with sessions() as db:
            await db.execute(text(
                "UPDATE price_alerts SET version = version + 1, updated_at = now() "
                "WHERE id IN (SELECT id FROM price_alerts LIMIT 20)"
            ))
            await db.commit()
        samples = []
        for _ in range(50):
            t0 = time.perf_counter()
            changed = await load_changed_alerts(lock, since)
            samples.append(time.perf_counter() - t0)
        print(f"  ... with {len(changed)} changed: {ms(samples)}")

        alerts = await load_alerts(lock)  # the 20 just changed have new versions
        offset = 0
        for size in (1, 100, 2_000):
            samples = []
            for _ in range(5):
                chunk = alerts[offset:offset + size]
                offset = offset + size
                requests = []
                for alert in chunk:
                    value = alert.target
                    title, body, data = alert_message(Firing(alert, value), Decimal(100), 1.0)
                    requests.append(FireRequest(alert, value, uuid.uuid4(), title, body, data, clock.utc_now()))
                t0 = time.perf_counter()
                done = await fire(lock, requests, clock.utc_now())
                samples.append(time.perf_counter() - t0)
                assert len(done) == len(chunk), (len(done), len(chunk))
            print(f"  fire {size:>5,} alerts + notifications in one statement: {ms(samples)}")
        # The same firings again: every one refused (a stale copy, a second leader).
        t0 = time.perf_counter()
        again = await fire(lock, requests, clock.utc_now())
        print(f"  the last {len(requests):,} fired again: {len(again)} fired, {(time.perf_counter() - t0) * 1000:.1f} ms")
        repeating = [a for a in alerts[:offset] if a.repeat][:1000]
        t0 = time.perf_counter()
        armed = await rearm(lock, [_bumped(a) for a in repeating], clock.utc_now())
        print(f"  re-arm {len(repeating):,} repeating alerts in one statement: {(time.perf_counter() - t0) * 1000:.1f} ms ({len(armed)} armed)")
    finally:
        await lock.close()


async def _timed_pages(lock, samples: list[float]):
    pages = load_alert_pages(lock)
    while True:
        t0 = time.perf_counter()
        try:
            page = await anext(pages)
        except StopAsyncIteration:
            return
        samples.append(time.perf_counter() - t0)
        yield page


def _bumped(alert: WatchedAlert) -> WatchedAlert:
    from dataclasses import replace

    return replace(alert, version=2, armed=False)


class CrossingFeed:
    """Bitcoin swings 99 -> 101 every 400 ms: the repeating "above 100.5" fires, and re-arms at 99."""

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
                await asyncio.sleep(0.2)
                if price == "101":
                    self.sent[swing] = time.perf_counter()
                yield Tick("bitcoin", Decimal(price), start + timedelta(milliseconds=step), "coinbase")
        await asyncio.Event().wait()


async def measure_latency(sessions, redis, swings: int) -> None:
    print(f"\nLATENCY (a running leader, {swings} firings: price arrives -> notification committed)")
    async with sessions() as db:
        await db.execute(text("TRUNCATE price_alerts, notifications"))
        user_id = await db.scalar(text("SELECT id FROM users LIMIT 1"))
        await db.execute(text(
            "INSERT INTO price_alerts (id, user_id, coin_id, kind, target_price, currency, repeat, status, armed, "
            "version, trigger_count, created_at, updated_at) "
            "VALUES (gen_random_uuid(), :u, 'bitcoin', 'PRICE_ABOVE', 100.5, 'USD', true, 'ACTIVE', true, 1, 0, now(), now())"
        ), {"u": user_id})
        await db.commit()
    lock = LeaderLock(settings.test_database_url, wait_seconds=1.0)
    await lock.acquire()
    sent: dict[int, float] = {}
    delays = []
    watcher = AlertWatcher(lock, now=clock.utc_now)
    real_flush = watcher.flush

    async def timed_flush():
        fired, armed = await real_flush()
        if fired > 0:
            delays.append(time.perf_counter() - sent[max(sent)])
        return fired, armed

    watcher.flush = timed_flush
    engine = MarketEngine(lock, redis, lambda c, s: CrossingFeed(swings, sent), 0.25, 5.0, 1.0,
                          alerts=watcher, alert_interval_seconds=settings.alert_interval_ms / 1000)
    stop = asyncio.Event()
    running = asyncio.create_task(engine.run(stop))
    for _ in range(swings * 10):
        if len(delays) >= swings:
            break
        await asyncio.sleep(0.1)
    stop.set()
    await asyncio.wait_for(running, 10)
    await lock.close()
    print(f"  {len(delays)} firings (flush every {settings.alert_interval_ms} ms): {ms(delays)}")


async def main(count: int, ticks: int, swings: int) -> None:
    measure_book(count, ticks)
    settings.redis_url = REDIS_URL
    engine = create_db_engine(settings.test_database_url)
    sessions = async_sessionmaker(bind=engine, expire_on_commit=False)
    redis = make_redis(url=REDIS_URL)
    await redis.flushdb()
    print("\nBuilding the tables ...", flush=True)
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.drop_all)
        await connection.run_sync(Base.metadata.create_all)
    async with sessions() as db:
        await seed_market(db)
        await db.commit()
    await measure_database(count, sessions)
    await measure_latency(sessions, redis, swings)
    await redis.flushdb()
    await redis.aclose()
    await engine.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--alerts", type=int, default=100_000)
    parser.add_argument("--ticks", type=int, default=200_000)
    parser.add_argument("--swings", type=int, default=30)
    arguments = parser.parse_args()
    asyncio.run(main(arguments.alerts, arguments.ticks, arguments.swings))
