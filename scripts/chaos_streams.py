"""
Phase 8: thousands of phones on the live stream, held while the system is
broken on purpose (docs/PHASE_8A_SUMMARY.md, "Chaos"). Each phone follows
the protocol the apps follow (docs/STREAM_PROTOCOL.md):

    connect -> hello -> subscribe -> snapshot -> quotes / heartbeats ...
    a `closing` message  -> wait its retryMs -> connect again
    the socket just dies -> back off 0.5-5 s with jitter -> connect again

Every few seconds one line: how many phones are connected, the newest batch
number any phone has (`seq`) and how fast it grows, how many CONNECTED
phones are behind it, reconnects, closings by reason, failed connects.

    UP TO DATE = this phone's last seq is within 2 s (8 batches) of the
    newest seq any phone has seen, OR it heard from the server in the last
    second (a phone that only watches quiet coins sees fewer batches).

RUN IT INSIDE THE COMPOSE NETWORK (FlagKit's finding: Colima's port
forwarder dies past ~4,000 connections from the Mac), through nginx:

    COMPOSE_STREAM_MAX_PER_IP=10000 docker compose up -d api
    docker run --rm --network cryptotracker-api_internal --ulimit nofile=65536:65536 \\
        -v "$PWD/scripts:/app/scripts:ro" cryptotracker-api:local \\
        python -m scripts.chaos_streams --sockets 3000 --seconds 600

and break things from another terminal while it runs (the summary's
"Chaos" table lists what was done and when).
"""

import argparse
import asyncio
import json
import random
import re
import statistics
import time
from collections import Counter
from datetime import UTC, datetime

import websockets

SEQ = re.compile(r'"seq":(\d+|null)')
TYPE = re.compile(r'"type":"(\w+)"')
COINS = ["bitcoin", "ethereum", "solana", "xrp", "dogecoin"]
BEHIND_BATCHES = 8  # 2 s of batches (one every 250 ms)


class Phone:
    def __init__(self, number: int):
        self.number = number
        self.connected = False
        self.last_seq = 0
        self.last_message_at = 0.0
        self.down_since: float | None = None
        self.connections = 0


class Fleet:
    def __init__(self, url: str, compression: str | None = "deflate"):
        self.url = url
        self.compression = compression
        self.phones: list[Phone] = []
        self.reconnect_seconds: list[float] = []
        self.closings: Counter = Counter()
        self.connect_failures = 0
        self.drops = 0  # sockets that died without a `closing`
        self.max_seq = 0
        self.stop = False

    def newest(self, seq: int) -> None:
        if seq > self.max_seq:
            self.max_seq = seq


async def run_phone(fleet: Fleet, phone: Phone) -> None:
    failures = 0
    while not fleet.stop:
        retry_ms = None
        try:
            async with websockets.connect(
                fleet.url, open_timeout=5, close_timeout=1, max_size=2**20, compression=fleet.compression,
            ) as socket:
                async for raw in socket:
                    kind_match = TYPE.search(raw, 0, 40)
                    kind = kind_match.group(1) if kind_match else "?"
                    now = time.monotonic()
                    if kind == "hello":
                        await socket.send(json.dumps({"type": "subscribe", "coins": COINS, "throttleMs": 1000}))
                        continue
                    if kind == "closing":
                        message = json.loads(raw)
                        fleet.closings[message.get("reason")] += 1
                        retry_ms = message.get("retryMs")
                        continue
                    seq_match = SEQ.search(raw, 0, 80)
                    if seq_match and seq_match.group(1) != "null":
                        seq = int(seq_match.group(1))
                        phone.last_seq = seq
                        fleet.newest(seq)
                    phone.last_message_at = now
                    if kind == "snapshot":
                        failures = 0
                        phone.connections = phone.connections + 1
                        if phone.down_since is not None:
                            fleet.reconnect_seconds.append(now - phone.down_since)
                            phone.down_since = None
                        phone.connected = True
        except (OSError, TimeoutError, websockets.WebSocketException):
            if not phone.connected:
                fleet.connect_failures = fleet.connect_failures + 1
                failures = failures + 1
        if phone.connected:
            if retry_ms is None:
                fleet.drops = fleet.drops + 1
            phone.connected = False
            phone.down_since = time.monotonic()
        if fleet.stop:
            return
        if retry_ms is not None:
            await asyncio.sleep(retry_ms / 1000)  # what the server asked for (spread on purpose)
        else:
            # Exponential back-off with full jitter: a thousand phones that
            # lost their server at once must not come back at once.
            await asyncio.sleep(random.uniform(0.5, min(5.0, 0.5 * 2 ** min(failures, 4))))


def report(fleet: Fleet, started: float, last: dict) -> dict:
    now = time.monotonic()
    connected = [phone for phone in fleet.phones if phone.connected]
    behind = 0
    for phone in connected:
        if phone.last_seq < fleet.max_seq - BEHIND_BATCHES and now - phone.last_message_at > 1.0:
            behind = behind + 1
    silent = sum(1 for phone in connected if now - phone.last_message_at > 20)
    elapsed = now - last["at"]
    rate = (fleet.max_seq - last["seq"]) / elapsed if elapsed > 0 else 0
    reconnects = len(fleet.reconnect_seconds) - last["reconnects"]
    line = {
        "t": datetime.now(UTC).strftime("%H:%M:%S"),
        "s": round(now - started),
        "connected": len(connected),
        "seq": fleet.max_seq,
        "seq_per_s": round(rate, 1),
        "behind": behind,
        "silent": silent,
        "reconnects": reconnects,
        "failed_connects": fleet.connect_failures - last["failures"],
        "drops": fleet.drops - last["drops"],
    }
    closings = fleet.closings - last["closings"]
    if closings:
        line["closings"] = dict(closings)
    print(json.dumps(line), flush=True)
    return {
        "at": now, "seq": fleet.max_seq, "reconnects": len(fleet.reconnect_seconds),
        "failures": fleet.connect_failures, "drops": fleet.drops, "closings": Counter(fleet.closings),
    }


def percentile(values: list[float], fraction: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(fraction * len(ordered)))]


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    parser.add_argument("--url", default="ws://proxy/v1/ws")
    parser.add_argument("--sockets", type=int, default=3000)
    parser.add_argument("--seconds", type=int, default=600)
    parser.add_argument("--ramp-per-second", type=int, default=250)
    parser.add_argument("--every", type=float, default=5.0, help="seconds between report lines")
    parser.add_argument(
        "--no-compression", action="store_true",
        help="don't offer permessage-deflate (as a phone whose WebSocket client can't compress)",
    )
    args = parser.parse_args()

    fleet = Fleet(args.url, None if args.no_compression else "deflate")
    started = time.monotonic()
    tasks = []
    last = {"at": started, "seq": 0, "reconnects": 0, "failures": 0, "drops": 0, "closings": Counter()}
    print(json.dumps({"opening": args.sockets, "url": args.url, "for_seconds": args.seconds}), flush=True)
    for number in range(args.sockets):
        phone = Phone(number)
        fleet.phones.append(phone)
        tasks.append(asyncio.create_task(run_phone(fleet, phone)))
        if number % args.ramp_per_second == args.ramp_per_second - 1:
            await asyncio.sleep(1)
    next_report = time.monotonic() + args.every
    while time.monotonic() - started < args.seconds:
        await asyncio.sleep(max(0.0, next_report - time.monotonic()))
        next_report = next_report + args.every
        last = report(fleet, started, last)

    # The verdict, before closing anything.
    now = time.monotonic()
    connected = [phone for phone in fleet.phones if phone.connected]
    up_to_date = 0
    for phone in connected:
        if phone.last_seq >= fleet.max_seq - BEHIND_BATCHES or now - phone.last_message_at <= 1.0:
            up_to_date = up_to_date + 1
    summary = {
        "sockets": args.sockets,
        "connected_at_end": len(connected),
        "up_to_date_at_end": up_to_date,
        "never_reconnected": sum(1 for phone in fleet.phones if not phone.connected),
        "reconnects": len(fleet.reconnect_seconds),
        "closings": dict(fleet.closings),
        "drops_without_closing": fleet.drops,
        "failed_connects": fleet.connect_failures,
        "max_connections_one_phone": max(phone.connections for phone in fleet.phones),
    }
    if fleet.reconnect_seconds:
        summary["reconnect_s"] = {
            "p50": round(statistics.median(fleet.reconnect_seconds), 2),
            "p99": round(percentile(fleet.reconnect_seconds, 0.99), 2),
            "max": round(max(fleet.reconnect_seconds), 2),
        }
    print(json.dumps({"summary": summary}), flush=True)
    fleet.stop = True
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


if __name__ == "__main__":
    asyncio.run(main())
