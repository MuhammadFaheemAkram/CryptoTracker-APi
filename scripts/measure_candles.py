"""
Phase 5's measurements: candles at full size.

    .venv/bin/python -m scripts.measure_candles [--repeat 200]

Uses the TEST database (rebuilt by every test run anyway) and Redis
database 4. Fills it like a server after 10 years:
    candles_1m   32 coins x 14 days   = 645,120 rows in 15 daily partitions
    candles_1h   32 coins x 365 days  = 280,320 rows
    candles_1d   32 coins x 10 years  = 116,896 rows

Reports:
    chart build     the GROUP BY query + JSON + gzip, per range (cache bypassed)
    chart cached    one Redis round trip, per range
    pruning         how many minute partitions the 1D query opens (EXPLAIN)
    leader write    one upsert of 32 open minutes, on a leader's connection
    builder         CPU per price added in memory
    roll-up         the every-minute job (3 hours from minutes, 2 days from hours)
    sizes           the tables and their indexes on disk
"""

import argparse
import asyncio
import statistics
import time
from datetime import timedelta
from decimal import Decimal

from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core import clock
from app.core.config import settings
from app.core.database import create_db_engine
from app.core.redis_client import make_redis
from app.ingester.candle_store import save_candles
from app.ingester.leader import LeaderLock
from app.market.candles import DAY, HOUR, RANGES, CandleBuilder, floor_to
from app.models import Base
from app.services.candle_partitions import create_missing_partitions, days_to_keep
from app.services.candle_sync import rollup_recent
from app.services.chart_service import ChartService
from app.services.market_seed import seed_market

REDIS_URL = "redis://localhost:6379/4"


def percentiles(samples: list[float]) -> str:
    ordered = sorted(samples)
    p99 = ordered[min(len(ordered) - 1, int(len(ordered) * 0.99))]
    return f"p50 {statistics.median(ordered):.2f} ms, p99 {p99:.2f} ms"


FILL_MINUTES = """
INSERT INTO candles_1m (coin_id, bucket_start, open, high, low, close, volume, open_at, close_at, final)
SELECT c.id, m, p, p * 1.001, p * 0.999, p, 0.5, m, m + interval '59 seconds', true
FROM coins c,
     generate_series(CAST(:start AS timestamptz), CAST(:end AS timestamptz) - interval '1 minute', interval '1 minute') AS m,
     LATERAL (SELECT CAST(100 + 10 * sin(extract(epoch FROM m) / 3600.0) AS numeric(38, 18)) AS p) AS price
"""

FILL_TABLE = """
INSERT INTO {table} (coin_id, bucket_start, open, high, low, close, volume)
SELECT c.id, b, p, p * 1.01, p * 0.99, p, 100
FROM coins c,
     generate_series(CAST(:start AS timestamptz), CAST(:end AS timestamptz) - CAST(:step AS interval), CAST(:step AS interval)) AS b,
     LATERAL (SELECT CAST(100 + 10 * sin(extract(epoch FROM b) / 86400.0) AS numeric(38, 18)) AS p) AS price
"""


async def main(repeat: int) -> None:
    engine = create_db_engine(settings.test_database_url)
    sessions = async_sessionmaker(bind=engine, expire_on_commit=False)
    redis = make_redis(url=REDIS_URL, decode=False)
    now = clock.utc_now()
    today = floor_to(now, DAY)

    print("Building the tables ...", flush=True)
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.drop_all)
        await connection.run_sync(Base.metadata.create_all)
    async with sessions() as session:
        await create_missing_partitions(session, days_to_keep(today.date()))
        await session.commit()
        await seed_market(session)
    started = time.perf_counter()
    async with sessions() as session:
        await session.execute(text(FILL_MINUTES), {"start": today - 14 * DAY, "end": floor_to(now, timedelta(minutes=1))})
        await session.execute(text(FILL_TABLE.format(table="candles_1h")),
                              {"start": floor_to(now, HOUR) - 365 * DAY, "end": floor_to(now, HOUR), "step": HOUR})
        await session.execute(text(FILL_TABLE.format(table="candles_1d")),
                              {"start": today - 3653 * DAY, "end": today, "step": DAY})
        await session.commit()
        for table in ("candles_1m", "candles_1h", "candles_1d"):
            await session.execute(text(f"ANALYZE {table}"))
        counts = []
        for table in ("candles_1m", "candles_1h", "candles_1d"):
            counts.append(await session.scalar(text(f"SELECT count(*) FROM {table}")))
    print(f"Filled in {time.perf_counter() - started:.1f} s: minutes {counts[0]:,}, hours {counts[1]:,}, days {counts[2]:,}.")

    print("\nCharts (bitcoin), built from PostgreSQL / read from Redis:")
    for name in RANGES:
        built = []
        cached = []
        for _ in range(repeat):
            await redis.delete(f"ct:chart:bitcoin:{name}")
            async with sessions() as session:
                service = ChartService(session, redis)
                started = time.perf_counter()
                document, _ = await service.chart("bitcoin", name)
                built.append((time.perf_counter() - started) * 1000)
                started = time.perf_counter()
                await service.chart("bitcoin", name)
                cached.append((time.perf_counter() - started) * 1000)
        print(f"  {name:4}  build {percentiles(built)}   cached {percentiles(cached)}   "
              f"{len(document.body) / 1024:.1f} KB, gzip {len(document.gzip_body) / 1024:.1f} KB")

    async with sessions() as session:
        window_end = floor_to(now, timedelta(minutes=5))
        plan = await session.execute(text(
            "EXPLAIN SELECT * FROM candles_1m WHERE coin_id = 'bitcoin' AND bucket_start >= :start AND bucket_start < :end"),
            {"start": window_end - DAY, "end": window_end})
        lines = [row[0] for row in plan.all()]
        opened = sum(1 for line in lines if "candles_1m_" in line and "Scan" in line)
        total = len(days_to_keep(today.date()))
        print(f"\nPruning: the 1D query opens {opened} of {total} minute partitions.")

    lock = LeaderLock(settings.test_database_url, wait_seconds=2)
    await lock.acquire()
    builder = CandleBuilder()
    coins = []
    async with sessions() as session:
        for (coin_id,) in (await session.execute(text("SELECT id FROM coins ORDER BY id"))).all():
            coins.append(coin_id)
    started = time.perf_counter()
    adds = 200_000
    for index in range(adds):
        builder.add(coins[index % len(coins)], Decimal("100.5") + index % 7, now + timedelta(microseconds=index), Decimal("0.01"))
    per_add = (time.perf_counter() - started) / adds * 1e6
    writes = []
    for round_ in range(repeat):
        for coin_id in coins:
            builder.add(coin_id, Decimal("101") + round_ % 3, now, Decimal("0.01"))
        candles = builder.take()
        started = time.perf_counter()
        await save_candles(lock, candles)
        writes.append((time.perf_counter() - started) * 1000)
    await lock.release()
    await lock.close()
    print(f"Builder: {per_add:.2f} µs per price in memory (1,000 prices/s = {per_add / 10:.3f} % of a core).")
    print(f"Leader write: 32 open minutes in one upsert, {percentiles(writes)}.")

    rollups = []
    for _ in range(max(5, repeat // 10)):
        async with sessions() as session:
            started = time.perf_counter()
            await rollup_recent(session, now)
            rollups.append((time.perf_counter() - started) * 1000)
    print(f"Roll-up (3 hours + 2 days, every coin): {percentiles(rollups)}.")

    async with sessions() as session:
        print("\nOn disk:")
        for table in ("candles_1m", "candles_1h", "candles_1d"):
            if table == "candles_1m":
                size = await session.scalar(text(
                    "SELECT sum(pg_total_relation_size(inhrelid)) FROM pg_inherits WHERE inhparent = 'candles_1m'::regclass"))
            else:
                size = await session.scalar(text(f"SELECT pg_total_relation_size('{table}')"))
            print(f"  {table}: {size / 1024 / 1024:.1f} MB")

    await redis.flushdb()
    await redis.aclose()
    await engine.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--repeat", type=int, default=200)
    asyncio.run(main(parser.parse_args().repeat))
