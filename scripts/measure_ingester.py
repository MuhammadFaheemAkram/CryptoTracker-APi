"""
Phase 2's measurements: what the ingester costs, and how long the market
stops when its leader dies.

    .venv/bin/python -m scripts.measure_ingester cpu
    .venv/bin/python -m scripts.measure_ingester failover [--rounds 5]

CPU (in this process, Redis database 4, nothing in PostgreSQL)
  The leader's hot path (walk -> apply -> publish every 250 ms) at two
  rates, measured as process CPU time per wall-clock second:
    ~1,000 ticks/s    the 32 coins every 32 ms
    ~10,000 ticks/s   1,000 coins (copies of the 32) every 100 ms
  plus the pieces alone: one step of the walk, apply(), one Redis batch.

FAILOVER (two real `python -m app.ingester` processes, the DEV database and
Redis database 1: stop your own ingesters first)
  A listener on the batch channel records when every batch arrives. Each
  round stops the current leader, either with kill -9 (a crash: PostgreSQL
  sees the connection drop) or SIGTERM (a deploy: final publish + unlock),
  then reports:
    silence   the longest gap between two batches around the takeover
              (batches normally arrive every 50 ms here)
    seq       whether batch numbers stayed consecutive (no gap, no repeat)
    price     whether the NEW leader's first batch carries the same Bitcoin
              price as the old leader's last one: the new leader continued
              the market instead of restarting it. The new leader logs
              "Leading as term N: ... starting after seq S", so its first
              batch is exactly seq S + 1 (timing can't tell: a graceful old
              leader unlocks BEFORE its process exits, so the two overlap)
  The stopped process is started again as the new standby.
"""

import argparse
import asyncio
import json
import os
import random
import re
import signal
import statistics
import sys
import tempfile
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from app.core.config import PROJECT_ROOT
from app.core.redis_client import make_redis
from app.market.simulated_feed import SimulatedFeed, simulated_coin
from app.market.snapshot import BATCH_CHANNEL, write_batch
from app.market.state import MarketState
from app.services.market_seed import load_seed_file

CPU_REDIS_URL = "redis://localhost:6379/4"
DEV_REDIS_URL = "redis://localhost:6379/1"
NOW = datetime(2026, 12, 14, tzinfo=UTC)


# --- CPU ------------------------------------------------------------------------


def make_coins(copies: int):
    """The 32 seed coins, `copies` times (bitcoin, bitcoin-1, ...)."""
    seed = load_seed_file()
    coins = []
    for copy in range(copies):
        for coin in seed:
            coin_id = coin.id if copy == 0 else f"{coin.id}-{copy}"
            coins.append(simulated_coin(coin_id, coin.sparkline_7d, coin.price, coin.change_24h_pct))
    return coins


def microseconds(seconds: float, count: int) -> float:
    return seconds / count * 1_000_000


async def measure_pieces(redis) -> None:
    coins = make_coins(1)
    feed = SimulatedFeed(coins, step_seconds=1, rng=random.Random(1), now=lambda: NOW)
    state = MarketState(known_coins={coin.coin_id for coin in coins})

    steps = 2000
    started = time.perf_counter()
    all_ticks = []
    for _ in range(steps):
        all_ticks.extend(feed.step())
    walk = time.perf_counter() - started

    started = time.perf_counter()
    for tick in all_ticks:
        state.apply(tick, NOW)
    apply = time.perf_counter() - started

    batch_times = []
    for _ in range(200):
        state.mark_all_for_publish()
        batch = state.take_publish_batch()
        started = time.perf_counter()
        await write_batch(redis, 1, 1, NOW, batch)
        batch_times.append(time.perf_counter() - started)

    print("Pieces (one coin's tick unless noted):")
    print(f"  walk one step       {microseconds(walk, len(all_ticks)):6.1f} us per tick")
    print(f"  MarketState.apply   {microseconds(apply, len(all_ticks)):6.1f} us per tick")
    print(f"  Redis batch of 32   {statistics.median(batch_times) * 1000:6.2f} ms median (Lua: hash + seq + publish)")


async def measure_rate(redis, copies: int, step_seconds: float, seconds: float) -> None:
    coins = make_coins(copies)
    feed = SimulatedFeed(coins, step_seconds=step_seconds, rng=random.Random(2))
    state = MarketState(known_coins={coin.coin_id for coin in coins})
    ticks = 0
    batches = 0

    async def consume():
        nonlocal ticks
        async for tick in feed.ticks():
            state.apply(tick, NOW)
            ticks = ticks + 1

    async def publish():
        nonlocal batches
        while True:
            await asyncio.sleep(0.25)
            batch = state.take_publish_batch()
            result = await write_batch(redis, 1, state.last_seq + 1, NOW, batch)
            state.last_seq = result.seq
            batches = batches + 1

    cpu_before = time.process_time()
    wall_before = time.perf_counter()
    tasks = [asyncio.create_task(consume()), asyncio.create_task(publish())]
    await asyncio.sleep(seconds)
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    cpu = time.process_time() - cpu_before
    wall = time.perf_counter() - wall_before
    print(
        f"  {len(coins):5} coins every {step_seconds * 1000:3.0f} ms: {ticks / wall:8,.0f} ticks/s, "
        f"{batches / wall:4.1f} batches/s, CPU {cpu / wall * 100:5.1f} % of one core, "
        f"{microseconds(cpu, ticks):5.1f} us CPU per tick"
    )


async def measure_cpu() -> None:
    redis = make_redis(url=CPU_REDIS_URL)
    if await redis.dbsize() > 0:
        print("Redis database 4 is not empty: refusing to measure there.")
        return
    try:
        await measure_pieces(redis)
        print("End to end (walk + apply + a batch every 250 ms), 10 s each:")
        await measure_rate(redis, copies=1, step_seconds=0.032, seconds=10)
        await measure_rate(redis, copies=31, step_seconds=0.1, seconds=10)
    finally:
        keys = await redis.keys("ct:market:*")
        if keys:
            await redis.delete(*keys)
        await redis.aclose()


# --- Failover -------------------------------------------------------------------


@dataclass
class Batch:
    arrived: float  # time.perf_counter()
    seq: int
    bitcoin: str | None


class Ingester:
    def __init__(self, name: str, log_dir: Path):
        self.name = name
        self.log_path = log_dir / f"ingester-{name}.log"
        self.process: asyncio.subprocess.Process | None = None

    async def start(self) -> None:
        environment = dict(os.environ)
        environment.update(
            {
                "REDIS_URL": DEV_REDIS_URL,
                "SIM_STEP_MS": "50",
                "PUBLISH_INTERVAL_MS": "50",
                "PERSIST_INTERVAL_SECONDS": "1",
                "LOCK_CHECK_SECONDS": "0.5",
                "LOG_LEVEL": "INFO",
            }
        )
        log = open(self.log_path, "a")
        self.process = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "app.ingester", cwd=PROJECT_ROOT, env=environment, stdout=log, stderr=log
        )

    def leads_term(self, term: int) -> bool:
        return f"Leading as term {term}:" in self.log_path.read_text()

    def started_after_seq(self, term: int) -> int | None:
        found = re.search(rf"Leading as term {term}: .* starting after seq (\d+)\.", self.log_path.read_text())
        if found is None:
            return None
        return int(found.group(1))

    async def stop(self, how: str) -> None:
        assert self.process is not None
        if how == "kill":
            self.process.send_signal(signal.SIGKILL)
        else:
            self.process.send_signal(signal.SIGTERM)
        await self.process.wait()


async def listen(redis, batches: list[Batch], ready: asyncio.Event) -> None:
    listener = redis.pubsub()
    await listener.subscribe(BATCH_CHANNEL)
    ready.set()
    async for message in listener.listen():
        if message["type"] != "message":
            continue
        body = json.loads(message["data"])
        bitcoin = None
        for quote in body["quotes"]:
            if quote["coinId"] == "bitcoin":
                bitcoin = quote["price"]
        batches.append(Batch(time.perf_counter(), body["seq"], bitcoin))


def bitcoin_up_to(batches: list[Batch], last_seq: int) -> str | None:
    """Bitcoin's price as of batch `last_seq` (the latest batch up to it that carried Bitcoin)."""
    price = None
    for batch in batches:
        if batch.seq <= last_seq and batch.bitcoin is not None:
            price = batch.bitcoin
    return price


def batch_number(batches: list[Batch], seq: int) -> Batch | None:
    for batch in batches:
        if batch.seq == seq:
            return batch
    return None


async def measure_failover(rounds: int) -> None:
    redis = make_redis(timeout_seconds=5, url=DEV_REDIS_URL)
    log_dir = Path(tempfile.mkdtemp(prefix="ct-failover-"))
    batches: list[Batch] = []
    ready = asyncio.Event()
    listening = asyncio.create_task(listen(redis, batches, ready))
    await ready.wait()

    ingesters = [Ingester("a", log_dir), Ingester("b", log_dir)]
    await ingesters[0].start()
    await asyncio.sleep(1.5)
    await ingesters[1].start()
    await asyncio.sleep(1.5)

    results = []
    try:
        for number in range(rounds * 2):
            how = "kill" if number % 2 == 0 else "term"
            term = int(await redis.get("ct:market:term"))
            leader = None
            for ingester in ingesters:
                if ingester.leads_term(term):
                    leader = ingester
            if leader is None:
                raise RuntimeError(f"no process logged term {term}")

            stopped_at = time.perf_counter()
            await leader.stop(how)
            await asyncio.sleep(1.0)
            # The stopped one comes back as the standby for the next round.
            await leader.start()
            await asyncio.sleep(1.0)

            around = []
            for batch in batches:
                if stopped_at - 0.5 <= batch.arrived <= stopped_at + 1.0:
                    around.append(batch)
            silence = 0.0
            for index in range(1, len(around)):
                silence = max(silence, around[index].arrived - around[index - 1].arrived)
            new_term = int(await redis.get("ct:market:term"))
            start_seq = None
            for ingester in ingesters:
                if start_seq is None:
                    start_seq = ingester.started_after_seq(new_term)
            takeover = None
            if start_seq is not None:
                takeover = batch_number(batches, start_seq + 1)
            continuous_price = takeover is not None and takeover.bitcoin == bitcoin_up_to(batches, start_seq)
            sequence = [batch.seq for batch in around]
            consecutive = sequence == list(range(sequence[0], sequence[0] + len(sequence)))
            results.append((how, silence, consecutive, continuous_price))
            print(
                f"  round {number + 1:2} {'kill -9' if how == 'kill' else 'SIGTERM'}: "
                f"longest silence {silence * 1000:6.1f} ms, seq consecutive: {consecutive}, "
                f"bitcoin continued: {continuous_price}"
            )
    finally:
        for ingester in ingesters:
            if ingester.process is not None and ingester.process.returncode is None:
                await ingester.stop("term")
        listening.cancel()
        await asyncio.gather(listening, return_exceptions=True)
        await redis.aclose()

    for how, label in [("kill", "kill -9"), ("term", "SIGTERM")]:
        silences = [silence * 1000 for kind, silence, _, _ in results if kind == how]
        print(f"{label}: longest silence median {statistics.median(silences):.0f} ms, worst {max(silences):.0f} ms (normal gap: 50 ms)")
    print(f"Logs: {log_dir}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("what", choices=["cpu", "failover"])
    parser.add_argument("--rounds", type=int, default=5, help="failover: rounds of each kind")
    arguments = parser.parse_args()
    if arguments.what == "cpu":
        asyncio.run(measure_cpu())
    else:
        asyncio.run(measure_failover(arguments.rounds))


if __name__ == "__main__":
    main()
