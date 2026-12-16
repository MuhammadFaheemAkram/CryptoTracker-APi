"""
Phase 6B's measurements: a heavy trader's ledger at the limit.

    .venv/bin/python -m scripts.measure_portfolio [--transactions 10000] [--repeat 50]

Uses the TEST database (rebuilt by every test run anyway) and Redis
database 4. Fills it like a server after 10 years:
    fx_rates          EUR / GBP / JPY, every business day since July 2010
    candles_1m / 1h / 1d   32 coins: 14 days / 1 year / 10 years
    portfolio_transactions  one person, N transactions over 32 coins and 10 years
                            (each coin: buy 2, sell 1, buy 2, ...: never below zero)

Reports:
    report          GET /me/portfolio's work in USD and in EUR: the SQL (with each
                    transaction's rate), the FIFO replay, the valuation
    writes          a BUY (no check) and a SELL (replays that coin's ledger)
    lock            many writes of ONE person at once: serialized, how fast
    history         each range built (cache bypassed) and from the cache;
                    how many minute partitions the 1D query opens
    sizes           the ledger table and its indexes on disk
"""

import argparse
import asyncio
import statistics
import time
import uuid
from datetime import timedelta
from decimal import Decimal

from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core import clock
from app.core.config import settings
from app.core.database import create_db_engine
from app.core.redis_client import make_redis
from app.domain.ledger import replay
from app.market.candles import DAY, HOUR, RANGES, chart_window, floor_to
from app.models import Base, User
from app.services.candle_partitions import create_missing_partitions, days_to_keep
from app.services.market_seed import seed_market
from app.services.market_view import MarketView
from app.services.portfolio_history import HISTORY_SQL, PortfolioHistoryService, grid_moments
from app.services.portfolio_service import LEDGER_SQL, PortfolioService, TransactionData

REDIS_URL = "redis://localhost:6379/4"


def percentiles(samples: list[float]) -> str:
    ordered = sorted(samples)
    p99 = ordered[min(len(ordered) - 1, int(len(ordered) * 0.99))]
    return f"p50 {statistics.median(ordered):.2f} ms, p99 {p99:.2f} ms"


FILL_RATES = """
INSERT INTO fx_rates (quote, day, rate)
SELECT q.quote, d::date, q.base + 0.05 * sin(extract(epoch FROM d) / 8640000.0)
FROM (VALUES ('EUR', 0.9), ('GBP', 0.78), ('JPY', 140.0)) AS q(quote, base),
     generate_series(DATE '2010-07-01', CAST(:today AS date), interval '1 day') AS d
WHERE extract(isodow FROM d) < 6
"""

FILL_MINUTES = """
INSERT INTO candles_1m (coin_id, bucket_start, open, high, low, close, volume, open_at, close_at, final)
SELECT c.id, m, p, p, p, p, 0.5, m, m + interval '59 seconds', true
FROM coins c,
     generate_series(CAST(:start AS timestamptz), CAST(:end AS timestamptz) - interval '1 minute', interval '1 minute') AS m,
     LATERAL (SELECT CAST(100 + 10 * sin(extract(epoch FROM m) / 3600.0) AS numeric(38, 18)) AS p) AS price
"""

FILL_TABLE = """
INSERT INTO {table} (coin_id, bucket_start, open, high, low, close, volume)
SELECT c.id, b, p, p, p, p, 100
FROM coins c,
     generate_series(CAST(:start AS timestamptz), CAST(:end AS timestamptz) - CAST(:step AS interval), CAST(:step AS interval)) AS b,
     LATERAL (SELECT CAST(100 + 10 * sin(extract(epoch FROM b) / 86400.0) AS numeric(38, 18)) AS p) AS price
"""

# N transactions spread over the coins and 10 years; per coin the k-th is a
# BUY of 2 when k is even and a SELL of 1 when odd: always something to sell.
FILL_LEDGER = """
WITH numbered AS (
    SELECT n, coins.id AS coin_id, (n / :coin_count) AS k
    FROM generate_series(0, :count - 1) AS n
    JOIN (SELECT id, row_number() OVER (ORDER BY id) - 1 AS i FROM coins ORDER BY id LIMIT :coin_count) AS coins
      ON coins.i = n % :coin_count
)
INSERT INTO portfolio_transactions
    (id, user_id, coin_id, type, amount, price, fee, currency, usd_rate, rate_date, executed_at, created_at, updated_at)
SELECT gen_random_uuid(), :user_id, coin_id,
       CASE WHEN k % 2 = 0 THEN 'BUY' ELSE 'SELL' END,
       CASE WHEN k % 2 = 0 THEN 2 ELSE 1 END,
       100 + (n % 50), 0.5,
       CASE WHEN n % 3 = 0 THEN 'EUR' ELSE 'USD' END,
       CASE WHEN n % 3 = 0 THEN 0.9 ELSE 1 END,
       CAST(CAST(:start AS timestamptz) + n * CAST(:step AS interval) AS date),
       CAST(:start AS timestamptz) + n * CAST(:step AS interval),
       now(), now()
FROM numbered
"""


async def main(count: int, repeat: int) -> None:
    settings.redis_url = REDIS_URL  # the market view's live prices: database 4 (empty: saved quotes)
    settings.portfolio_max_transactions = count + 1_000  # room for the writes measured below
    engine = create_db_engine(settings.test_database_url)
    sessions = async_sessionmaker(bind=engine, expire_on_commit=False)
    redis = make_redis(url=REDIS_URL, decode=False)
    await redis.flushdb()
    now = clock.utc_now()
    today = floor_to(now, DAY)

    print("Building the tables ...", flush=True)
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.drop_all)
        await connection.run_sync(Base.metadata.create_all)
    async with sessions() as db:
        await seed_market(db)
        await create_missing_partitions(db, days_to_keep(today.date()))
        await db.commit()
        user = User(email="trader@example.com", name="Heavy Trader", hashed_password="x")
        db.add(user)
        await db.commit()
        started = time.perf_counter()
        await db.execute(text(FILL_RATES), {"today": today.date()})
        await db.execute(text(FILL_MINUTES), {"start": today - 14 * DAY, "end": floor_to(now, HOUR)})
        await db.execute(text(FILL_TABLE.format(table="candles_1h")), {"start": today - 365 * DAY, "end": floor_to(now, HOUR), "step": HOUR})
        await db.execute(text(FILL_TABLE.format(table="candles_1d")), {"start": today - 3653 * DAY, "end": today, "step": DAY})
        start = today - 3650 * DAY
        await db.execute(text(FILL_LEDGER), {
            "count": count, "coin_count": 32, "user_id": user.id, "start": start,
            "step": (now - timedelta(days=1) - start) / count,
        })
        await db.execute(text("INSERT INTO portfolios (user_id, version, updated_at) VALUES (:u, 1, now())"), {"u": user.id})
        await db.commit()
        await db.execute(text("ANALYZE"))
        print(f"  filled in {time.perf_counter() - started:.1f} s: {count:,} transactions", flush=True)

    view = MarketView()
    print("\nREPORT (GET /me/portfolio, in-process)")
    for currency in ("USD", "EUR"):
        sql_ms, replay_ms, total_ms = [], [], []
        for _ in range(repeat):
            async with sessions() as db:
                service = PortfolioService(db, user, view)
                t0 = time.perf_counter()
                entries = await service.ledger_in(currency)
                t1 = time.perf_counter()
                replay(entries)
                t2 = time.perf_counter()
                await service.report(currency)
                t3 = time.perf_counter()
            sql_ms.append((t1 - t0) * 1000)
            replay_ms.append((t2 - t1) * 1000)
            total_ms.append((t3 - t2) * 1000)
        print(f"  {currency}: ledger SQL {percentiles(sql_ms)} | FIFO replay {percentiles(replay_ms)} | whole report {percentiles(total_ms)}")
    async with sessions() as db:
        plan = await db.execute(text("EXPLAIN (ANALYZE, BUFFERS) " + str(LEDGER_SQL)), {"user_id": user.id})
        for line in plan.scalars():
            if "Execution Time" in line or "Index" in line:
                print("   ", line.strip())

    print("\nWRITES (one coin's ledger: ~%d transactions)" % (count // 32))
    for kind in ("BUY", "SELL"):
        samples = []
        for index in range(repeat):
            async with sessions() as db:
                service = PortfolioService(db, user, view)
                t0 = time.perf_counter()
                await service.create(uuid.uuid4(), TransactionData(
                    coin_id="bitcoin", type=kind, amount=Decimal("0.001"),
                    price=Decimal(100), fee=Decimal(0), currency="USD",
                    executed_at=now - timedelta(minutes=repeat - index),
                ))
                samples.append((time.perf_counter() - t0) * 1000)
        print(f"  {kind}: {percentiles(samples)}")

    print("\nTHE LOCK (50 writes of ONE person at the same moment, 50 connections)")
    async def one_write(index: int) -> float:
        async with sessions() as db:
            t0 = time.perf_counter()
            await PortfolioService(db, user, view).create(uuid.uuid4(), TransactionData(
                coin_id="ethereum", type="SELL", amount=Decimal("0.0001"),
                price=Decimal(100), fee=Decimal(0), currency="USD",
                executed_at=now - timedelta(seconds=index),
            ))
            return (time.perf_counter() - t0) * 1000
    t0 = time.perf_counter()
    waits = await asyncio.gather(*[one_write(index) for index in range(50)])
    wall = time.perf_counter() - t0
    print(f"  all 50 committed in {wall * 1000:.0f} ms ({50 / wall:.0f} writes/s for one person); each waited {percentiles(waits)}")

    print("\nHISTORY (GET /me/portfolio/history)")
    for range_name in ("1D", "7D", "1M", "1Y", "ALL"):
        built = []
        cached = []
        points = 0
        for _ in range(max(5, repeat // 5)):
            await redis.flushdb()
            async with sessions() as db:
                service = PortfolioHistoryService(db, redis, user)
                t0 = time.perf_counter()
                body, _ = await service.history(range_name, "EUR")
                built.append((time.perf_counter() - t0) * 1000)
                t1 = time.perf_counter()
                await service.history(range_name, "EUR")
                cached.append((time.perf_counter() - t1) * 1000)
                points = body.count(b'"time"')
        print(f"  {range_name:>3}: built {percentiles(built)} ({points} points) | cached {percentiles(cached)}")
    async with sessions() as db:
        chart = RANGES["1D"]
        window = chart_window(chart, clock.utc_now(), None)
        moments = grid_moments(window.start, window.end, window.width, start)
        plan = await db.execute(
            text("EXPLAIN (ANALYZE) " + HISTORY_SQL.format(table="candles_1m")),
            {"first": moments[0], "last": moments[-1], "width": window.width, "user_id": user.id,
             "candle_width": timedelta(minutes=1), "lookback": timedelta(hours=1)},
        )
        lines = list(plan.scalars())
        scanned = set()
        for line in lines:
            if "candles_1m_" in line and "never executed" not in line:
                for word in line.split():
                    if word.startswith("candles_1m_"):
                        scanned.add(word)
        print(f"  1D: minute partitions opened: {len(scanned)} of {len(days_to_keep(today.date()))}")
        for line in lines:
            if "Execution Time" in line or "Subplans Removed" in line:
                print("   ", line.strip())

    async with sessions() as db:
        size = await db.execute(text(
            "SELECT pg_size_pretty(pg_table_size('portfolio_transactions')), "
            "pg_size_pretty(pg_indexes_size('portfolio_transactions'))"
        ))
        table, indexes = size.one()
        print(f"\nSIZES: portfolio_transactions {table}, its indexes {indexes} ({count:,} rows)")
    await redis.flushdb()
    await redis.aclose()
    await engine.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--transactions", type=int, default=10_000)
    parser.add_argument("--repeat", type=int, default=50)
    arguments = parser.parse_args()
    asyncio.run(main(arguments.transactions, arguments.repeat))
