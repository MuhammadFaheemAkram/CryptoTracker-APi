"""
Phase 4's measurements: thousands of real phones on GET /v1/ws.

    .venv/bin/python -m scripts.measure_stream [--sockets 2000] [--seconds 20]
                                               [--deflate on|off] [--storm term|kill|none]

Runs, on this machine (the DEV database for the ingester's lock, Redis
database 4; stop your own ingesters first):
  - one `python -m app.ingester` with the simulated market (every coin moves
    every 100 ms, so every batch carries every coin: the busiest market);
  - API process A on port 8017 (and B on 8018 for the storm), uvicorn with
    per-message compression on or off;
  - N phones in THIS process, each subscribed to "all" at 1,000 ms (the
    apps' fastest setting, the list screen).

Reports:
  age        how old the FRESHEST quote in each message is when the phone
             gets it (exchange tick -> phone). Includes the 250 ms batching and
             the wait for the phone's next 1 s slot, so ~125-600 ms is normal;
             it grows when the server can't keep up.
  memory     API A's RSS with N phones minus with none, per phone
  CPU        API A's CPU time / wall time, per 1,000 phones
  storm      A is stopped (SIGTERM: a deploy with "closing" + random retryMs;
             or kill -9: a crash, phones reconnect at once) and every phone
             reconnects to B: how long until all have a snapshot again, the
             busiest second, failed connection attempts
"""

import argparse
import asyncio
import json
import os
import random
import signal
import statistics
import subprocess
import sys
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path

import websockets

from app.core.redis_client import make_redis

REDIS_URL = "redis://localhost:6379/4"
PORT_A = 8017
PORT_B = 8018


def rss_mb(pid: int) -> float:
    text = subprocess.run(["ps", "-o", "rss=", "-p", str(pid)], capture_output=True, text=True).stdout.strip()
    return int(text) / 1024


async def settled_rss_mb(pid: int) -> float:
    """The median of 5 samples: one sample right after start-up or a burst is noise."""
    samples = []
    for _ in range(5):
        samples.append(rss_mb(pid))
        await asyncio.sleep(0.3)
    return statistics.median(samples)


def cpu_seconds(pid: int) -> float:
    text = subprocess.run(["ps", "-o", "time=", "-p", str(pid)], capture_output=True, text=True).stdout.strip()
    total = 0.0
    for part in text.split(":"):
        total = total * 60 + float(part)
    return total


def percentile(values: list[float], fraction: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(len(ordered) * fraction))]


class Stats:
    def __init__(self):
        self.recording = False
        self.ages_ms: list[float] = []
        self.messages = 0
        self.reconnected_at: list[float] = []
        self.failed_connects = 0
        self.close_codes: dict[int | None, int] = {}


async def phone(number: int, ports: list[int], stats: Stats, connected: asyncio.Event, counter: list[int], total: int) -> None:
    """
    One phone: connect, subscribe to all at 1 s, read. When the server ends
    the connection, wait its retryMs (none after a crash) and go to the next
    port. A connection attempt that fails is retried after 0.2-1 s, as the
    apps would.
    """
    port_index = 0
    first = True
    while True:
        opened = False
        retry_ms = None
        try:
            async with websockets.connect(
                f"ws://127.0.0.1:{ports[port_index]}/v1/ws", open_timeout=20, close_timeout=2, max_queue=None
            ) as connection:
                opened = True
                await connection.send(json.dumps({"type": "subscribe", "coins": "all", "throttleMs": 1000}))
                async for raw in connection:
                    message = json.loads(raw)
                    kind = message["type"]
                    if kind == "snapshot":
                        if first:
                            first = False
                            counter[0] = counter[0] + 1
                            if counter[0] == total:
                                connected.set()
                        else:
                            stats.reconnected_at.append(time.monotonic())
                    elif kind == "quotes" and stats.recording:
                        newest = max(datetime.fromisoformat(item["updatedAt"]) for item in message["quotes"])
                        stats.ages_ms.append((datetime.now(UTC) - newest).total_seconds() * 1000)
                        stats.messages = stats.messages + 1
                    elif kind == "closing":
                        retry_ms = message.get("retryMs")
        except (OSError, websockets.WebSocketException, TimeoutError):
            if not opened:
                stats.failed_connects = stats.failed_connects + 1
                await asyncio.sleep(random.uniform(0.2, 1.0))
                continue  # the same port again
        if opened:
            code = connection.close_code
            stats.close_codes[code] = stats.close_codes.get(code, 0) + 1
        if port_index + 1 >= len(ports):
            return
        port_index = port_index + 1
        await asyncio.sleep((retry_ms or 0) / 1000)  # a crash gives no retryMs: back at once


def start(command: list[str], environment: dict, log: Path) -> subprocess.Popen:
    with open(log, "w") as output:
        return subprocess.Popen(command, stdout=output, stderr=subprocess.STDOUT, env=environment)


async def wait_ready(port: int) -> None:
    import httpx

    async with httpx.AsyncClient() as client:
        async with asyncio.timeout(20):
            while True:
                try:
                    if (await client.get(f"http://127.0.0.1:{port}/ready")).status_code == 200:
                        return
                except httpx.HTTPError:
                    pass
                await asyncio.sleep(0.2)


async def main(sockets: int, seconds: float, deflate: str, storm: str) -> None:
    logs = Path(tempfile.mkdtemp(prefix="ct-stream-"))
    # Every phone here comes from 127.0.0.1: the per-IP limit (50) is lifted.
    environment = dict(
        os.environ, REDIS_URL=REDIS_URL, MARKET_FEED="simulated", SIM_STEP_MS="100", LOG_LEVEL="WARNING",
        STREAM_MAX_CONNECTIONS_PER_IP="100000",
    )
    uvicorn = [sys.executable, "-m", "uvicorn", "app.main:app", "--host", "127.0.0.1", "--log-level", "warning",
               "--ws-per-message-deflate", "true" if deflate == "on" else "false", "--backlog", "2048"]
    processes = []
    try:
        ingester = start([sys.executable, "-m", "app.ingester"], environment, logs / "ingester.log")
        processes.append(ingester)
        api_a = start(uvicorn + ["--port", str(PORT_A)], environment, logs / "api_a.log")
        processes.append(api_a)
        api_b = None
        if storm != "none":
            api_b = start(uvicorn + ["--port", str(PORT_B)], environment, logs / "api_b.log")
            processes.append(api_b)
        await wait_ready(PORT_A)
        if api_b is not None:
            await wait_ready(PORT_B)
        await asyncio.sleep(5)  # past start-up (imports, the first catalogue load)
        rss_before = await settled_rss_mb(api_a.pid)

        stats = Stats()
        connected = asyncio.Event()
        counter = [0]
        ports = [PORT_A] if storm == "none" else [PORT_A, PORT_B]
        started = time.monotonic()
        tasks = []
        for number in range(sockets):
            tasks.append(asyncio.create_task(phone(number, ports, stats, connected, counter, sockets)))
            if number % 100 == 99:
                await asyncio.sleep(0.05)  # 2,000 SYNs at once would overflow the kernel's listen backlog (128)
        async with asyncio.timeout(120):
            await connected.wait()
        connect_seconds = time.monotonic() - started
        await asyncio.sleep(3)
        rss_after = await settled_rss_mb(api_a.pid)

        cpu_before = cpu_seconds(api_a.pid)
        client_cpu_before = time.process_time()
        stats.recording = True
        window_started = time.monotonic()
        await asyncio.sleep(seconds)
        stats.recording = False
        wall = time.monotonic() - window_started
        cpu = cpu_seconds(api_a.pid) - cpu_before
        client_cpu = time.process_time() - client_cpu_before

        print(f"Phones: {sockets} connected and subscribed in {connect_seconds:.1f} s "
              f"({stats.failed_connects} failed attempts); compression {deflate}.")
        print(f"Window: {wall:.0f} s, {stats.messages} messages ({stats.messages / wall:.0f}/s, "
              f"{stats.messages / wall / sockets:.2f} per phone per second).")
        if stats.ages_ms:
            print(f"Freshest quote's age at the phone: p50 {statistics.median(stats.ages_ms):.0f} ms, "
                  f"p90 {percentile(stats.ages_ms, 0.9):.0f} ms, p99 {percentile(stats.ages_ms, 0.99):.0f} ms, "
                  f"max {max(stats.ages_ms):.0f} ms.")
        print(f"API A memory: {rss_before:.0f} MB -> {rss_after:.0f} MB = {(rss_after - rss_before) * 1024 / sockets:.1f} KB per phone.")
        print(f"API A CPU: {cpu / wall * 100:.1f} % of one core = {cpu / wall * 100 / sockets * 1000:.1f} % per 1,000 phones.")
        print(f"(This process, the {sockets} phones: {client_cpu / wall * 100:.0f} % of one core.)")

        if storm != "none":
            stats.failed_connects = 0
            stats.reconnected_at.clear()
            stopped_at = time.monotonic()
            api_a.send_signal(signal.SIGTERM if storm == "term" else signal.SIGKILL)
            try:
                async with asyncio.timeout(90):
                    while len(stats.reconnected_at) < sockets:
                        await asyncio.sleep(0.1)
            except TimeoutError:
                pass
            times = sorted(moment - stopped_at for moment in stats.reconnected_at)
            per_second: dict[int, int] = {}
            for moment in times:
                per_second[int(moment)] = per_second.get(int(moment), 0) + 1
            if times:
                print(f"Storm ({'SIGTERM' if storm == 'term' else 'kill -9'}): {len(times)}/{sockets} back on B; "
                      f"50 % after {percentile(times, 0.5):.1f} s, 99 % after {percentile(times, 0.99):.1f} s, "
                      f"all after {times[-1]:.1f} s; busiest second {max(per_second.values())} reconnects; "
                      f"{stats.failed_connects} failed attempts; close codes {stats.close_codes}.")
            else:
                print(f"Storm: nobody reconnected; close codes {stats.close_codes}.")
            if api_a.poll() is None:
                api_a.wait(timeout=15)

        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    finally:
        for process in processes:
            if process.poll() is None:
                process.send_signal(signal.SIGTERM)
        for process in processes:
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
        redis = make_redis(url=REDIS_URL)
        await redis.flushdb()
        await redis.aclose()
        print(f"Logs: {logs}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--sockets", type=int, default=2000)
    parser.add_argument("--seconds", type=float, default=20)
    parser.add_argument("--deflate", choices=["on", "off"], default="on")
    parser.add_argument("--storm", choices=["term", "kill", "none"], default="term")
    arguments = parser.parse_args()
    asyncio.run(main(arguments.sockets, arguments.seconds, arguments.deflate, arguments.storm))
