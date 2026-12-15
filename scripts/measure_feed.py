"""
Phase 3's measurements, on the REAL market (needs the internet):

    .venv/bin/python -m scripts.measure_feed [--seconds 60]

Uses the DEV database and Redis database 1 (stop your own ingesters first):
  1. refreshes coin_sources from Coinbase's real product list (as the worker
     would), so the coins Coinbase trades are mapped;
  2. starts one `python -m app.ingester` with MARKET_FEED=live;
  3. listens to the market's batch channel for N seconds, like the API will
     in Phase 4, and reports:

    lag       exchange time (a quote's updatedAt) -> the batch reaching a
              subscriber, for Coinbase TRADES (a new price) and for re-sends
              (a heartbeat's time). Each coin's first sighting is skipped. Includes the 250 ms batching on purpose:
              it's what a phone would see, before its own network.
    sources   how many coins each source gives, and how many are stale at
              the end (app/market/freshness.py)
    CPU       the ingester's CPU time / wall time over the window
    stop      SIGTERM -> the process exits (final batch + save + unlock)
    calls     CoinGecko calls the ingester made (from its log)
"""

import argparse
import asyncio
import json
import os
import signal
import statistics
import subprocess
import sys
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path

from app.core.database import SessionLocal
from app.core.redis_client import make_redis
from app.integrations.coinbase import fetch_products
from app.integrations.http import make_http_client
from app.market.freshness import is_stale
from app.market.snapshot import BATCH_CHANNEL, read_snapshot
from app.services.sources_refresh import refresh_sources

DEV_REDIS_URL = "redis://localhost:6379/1"


def cpu_seconds(pid: int) -> float:
    """`ps -o time=` -> seconds (formats "0:01.23" or "1:02:03.45")."""
    text = subprocess.run(["ps", "-o", "time=", "-p", str(pid)], capture_output=True, text=True).stdout.strip()
    total = 0.0
    for part in text.split(":"):
        total = total * 60 + float(part)
    return total


def percentile(values: list[float], fraction: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(len(ordered) * fraction))]


async def main(seconds: float, dump_path: str | None) -> None:
    async with make_http_client("https://api.exchange.coinbase.com") as http:
        products = await fetch_products(http)
    async with SessionLocal() as session:
        report = await refresh_sources(session, products)
    print(f"Sources: {report}.")

    redis = make_redis(timeout_seconds=5, url=DEV_REDIS_URL)

    log_path = Path(tempfile.mkdtemp(prefix="ct-feed-")) / "ingester.log"
    environment = dict(os.environ, MARKET_FEED="live", REDIS_URL=DEV_REDIS_URL)
    with open(log_path, "w") as log:
        process = subprocess.Popen([sys.executable, "-m", "app.ingester"], stdout=log, stderr=subprocess.STDOUT, env=environment)
    await asyncio.sleep(4)  # leading, connected, the snapshot tickers in
    # Listen only from now on. Subscribing earlier buffered the start-up
    # batches (the inherited quotes, Coinbase's minutes-old snapshot tickers)
    # and timed them when READ: they looked like trades 20-90 s late.
    pubsub = redis.pubsub()
    await pubsub.subscribe(BATCH_CHANNEL)
    cpu_before = cpu_seconds(process.pid)
    started = time.monotonic()

    last_price: dict[str, str] = {}
    trade_lags = []
    worst = []
    resend_lags = []
    batches = 0
    dump = open(dump_path, "w") if dump_path else None
    try:
        while time.monotonic() - started < seconds:
            message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
            if message is None:
                continue
            arrived = datetime.now(UTC)
            batches = batches + 1
            batch = json.loads(message["data"])
            if dump is not None:
                dump.write(json.dumps({"arrived": arrived.isoformat(), "seq": batch.get("seq"), "quotes": batch["quotes"]}) + "\n")
            for quote in batch["quotes"]:
                if quote["source"] != "coinbase":
                    continue
                lag = (arrived - datetime.fromisoformat(quote["updatedAt"])).total_seconds() * 1000
                if quote["coinId"] not in last_price:
                    # The first sighting is only a baseline: it may be a
                    # snapshot ticker (a trade from minutes ago) or a 15 s
                    # re-send, and would count as a "trade" with a huge lag.
                    last_price[quote["coinId"]] = quote["price"]
                    continue
                if last_price.get(quote["coinId"]) == quote["price"]:
                    resend_lags.append(lag)
                else:
                    trade_lags.append(lag)
                    worst.append((lag, quote["coinId"], last_price[quote["coinId"]], quote["price"], quote["updatedAt"]))
                last_price[quote["coinId"]] = quote["price"]
        wall = time.monotonic() - started
        cpu = cpu_seconds(process.pid) - cpu_before
        snapshot = await read_snapshot(redis)
    finally:
        stopping = time.monotonic()
        process.send_signal(signal.SIGTERM)
        try:
            process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
        stop_seconds = time.monotonic() - stopping
        await pubsub.aclose()
        if dump is not None:
            dump.close()

    by_source: dict[str, int] = {}
    stale = []
    now = datetime.now(UTC)
    for coin_id, entry in snapshot.quotes.items():
        by_source[entry["source"]] = by_source.get(entry["source"], 0) + 1
        if is_stale(entry["source"], datetime.fromisoformat(entry["updatedAt"]), now):
            stale.append(f"{coin_id} ({entry['source']}, updated {entry['updatedAt'][:19]})")
    await redis.aclose()

    calls = 0
    for line in log_path.read_text().splitlines():
        if "api.coingecko.com" in line and "HTTP Request" in line:
            calls = calls + 1

    print(f"Window: {wall:.0f} s, {batches} batches ({batches / wall:.1f}/s).")
    if trade_lags:
        print(
            f"Lag, exchange trade -> subscriber: p50 {statistics.median(trade_lags):.0f} ms, "
            f"p90 {percentile(trade_lags, 0.9):.0f} ms, p99 {percentile(trade_lags, 0.99):.0f} ms ({len(trade_lags)} trades)"
        )
    worst.sort(reverse=True)
    for lag, coin_id, before, after, updated in worst[:3]:
        print(f"  slowest: {coin_id} {before} -> {after}, updatedAt {updated}, {lag:.0f} ms")
    if resend_lags:
        print(f"Lag, heartbeat re-send -> subscriber: p50 {statistics.median(resend_lags):.0f} ms ({len(resend_lags)} re-sends)")
    print(f"Coins by source: {by_source}.")
    print(f"Stale at the end: {len(stale)}{': ' + '; '.join(stale) if stale else ''}.")
    print(f"Ingester CPU: {cpu:.2f} s over {wall:.0f} s = {cpu / wall * 100:.2f} % of one core.")
    print(f"Graceful stop (SIGTERM -> exit): {stop_seconds:.2f} s.")
    print(f"CoinGecko calls during the run (incl. start-up): {calls}. Log: {log_path}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--seconds", type=float, default=60)
    parser.add_argument("--dump", help="write every batch (with its arrival time) to this JSON-lines file")
    arguments = parser.parse_args()
    asyncio.run(main(arguments.seconds, arguments.dump))
