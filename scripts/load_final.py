"""
THE FINAL LOAD TEST (Phase 8B): the REST API under a rising, steady arrival
rate, through nginx, while thousands of phones hold the stream.

Run it INSIDE the Compose network, from the app image (it needs the stack's
DATABASE_URL and JWT secret, which `docker compose run` gives it):

    docker compose run --rm --no-deps -v "$PWD/scripts:/app/scripts:ro" api \\
        python -m scripts.load_final --people 400 --rates 100,200,400,800,1200,1600 --step-seconds 30

and, for the phones at the same time, scripts/chaos_streams.py in another
container (README: "Run it like production").

WHAT A "PERSON" DOES (the apps' screens, weighted by how often they open):
    the market list (with its ETag: mostly 304), the live quotes, a coin's
    chart, the watchlist, the portfolio in euros and its history, the
    transaction list, the notifications, the alerts; and, now and then, a
    purchase, a star / unstar, a new alert and its deletion.

OPEN LOOP, NOT CLOSED (the classic load-test mistake, "coordinated omission"):
a closed loop sends the next request when the previous answer arrives, so a
slow server makes the load generator slow down too, and the slowness hides
itself. Here requests are SCHEDULED at a fixed rate (request i at
start + i / rate), and each one's latency counts from when it SHOULD have
been sent. If the server falls behind, the queueing shows up in the numbers,
as a real user would feel it.

PEOPLE are made DIRECTLY in the database (the same code as the seed) and
their tokens minted with the stack's secret: logging in 400 people through
the API would meet the login limit (20 a minute per address) for an hour,
and argon2 is slow ON PURPOSE (it's measured apart: --logins). Their
watchlists, purchases and alerts are made through the API. They are deleted
at the end (their data goes with them: ON DELETE CASCADE).

Steps stop early when a step's errors pass 1 % or its p99 passes 1 s: the
step before is the capacity of this setup.

Never prints a token or a password.
"""

import argparse
import asyncio
import collections
import multiprocessing
import os
import random
import secrets
import time
import uuid
from datetime import UTC, datetime, timedelta

import httpx

BASE = os.environ.get("LOAD_BASE_URL", "http://proxy")
API = f"{BASE}/v1"
RANGES = ["LIVE", "1D", "7D", "1M", "1Y", "ALL"]
WORKERS = 4  # processes generating the load (one Python process tops out well below what we need)
MAX_IN_FLIGHT = 3000  # per worker: past this the server is far behind; count it as an error


# ====================================================================== the people


async def make_people(count: int, run: str) -> list[dict]:
    """People in the database + an access token each, plus their data through the API."""
    from app.core.database import SessionLocal, engine
    from app.core.security import create_access_token, hash_password
    from app.models import User

    hashed = await hash_password(secrets.token_urlsafe(18))  # one hash for all: nobody logs in with it
    people = []
    async with SessionLocal() as session:
        for number in range(count):
            user = User(email=f"load-{run}-{number}@example.com", name=f"Load {number}", hashed_password=hashed)
            session.add(user)
            people.append(user)
        await session.commit()
    await engine.dispose()
    made = [{"id": str(user.id), "token": create_access_token(user.id, timedelta(hours=3))} for user in people]

    async with httpx.AsyncClient(base_url=API, trust_env=False, timeout=30) as client:
        coins = [coin["id"] for coin in (await client.get("/market/coins")).json()["coins"]]

        async def fill(person: dict) -> None:
            headers = {"Authorization": f"Bearer {person['token']}"}
            person["coins"] = coins
            for coin_id in random.sample(coins, 5):
                (await client.put(f"/me/watchlist/{coin_id}", headers=headers)).raise_for_status()
            for days_ago in (40, 20, 3):
                response = await client.post("/me/portfolio/transactions", headers=headers, json=purchase(random.choice(coins[:12]), days_ago))
                response.raise_for_status()
            for _ in range(2):
                (await client.post("/me/alerts", headers=headers, json=far_alert())).raise_for_status()

        for start in range(0, len(made), 25):
            await asyncio.gather(*(fill(person) for person in made[start:start + 25]))
    return made


async def delete_people(run: str) -> int:
    from sqlalchemy import delete

    from app.core.database import SessionLocal, engine
    from app.models import User

    async with SessionLocal() as session:
        result = await session.execute(delete(User).where(User.email.like(f"load-{run}-%@example.com")))
        await session.commit()
    await engine.dispose()
    return result.rowcount


def purchase(coin_id: str, days_ago: float) -> dict:
    moment = datetime.now(UTC) - timedelta(days=days_ago)
    return {"id": str(uuid.uuid4()), "coinId": coin_id, "type": "BUY", "amount": f"{random.uniform(0.01, 3):.6f}",
            "price": f"{random.uniform(1, 50000):.2f}", "currency": random.choice(["USD", "EUR"]),
            "executedAt": moment.isoformat()}


def far_alert() -> dict:
    """An alert that won't fire during the test (a price no coin will reach)."""
    return {"id": str(uuid.uuid4()), "coinId": "bitcoin", "kind": "PRICE_ABOVE", "price": "100000000", "currency": "USD"}


# ====================================================================== what a person does


class Person:
    def __init__(self, data: dict):
        self.headers = {"Authorization": f"Bearer {data['token']}"}
        self.coins = data["coins"]
        self.market_etag: str | None = None  # the app keeps the list's ETag between launches
        self.starred = False


async def market_list(client, person):
    headers = {"If-None-Match": person.market_etag} if person.market_etag else {}
    response = await client.get("/market/coins", headers=headers)
    if response.status_code == 200:
        person.market_etag = response.headers.get("etag")
    return "GET /market/coins", response


async def quotes(client, person):
    return "GET /market/quotes", await client.get("/market/quotes")


async def chart(client, person):
    coin_id = random.choice(person.coins[:20])  # people look at the big coins most
    return "GET /market/coins/{id}/chart", await client.get(f"/market/coins/{coin_id}/chart", params={"range": random.choice(RANGES)})


async def watchlist(client, person):
    return "GET /me/watchlist", await client.get("/me/watchlist", headers=person.headers)


async def portfolio(client, person):
    return "GET /me/portfolio", await client.get("/me/portfolio", params={"currency": "EUR"}, headers=person.headers)


async def history(client, person):
    params = {"range": random.choice(["1D", "7D", "1M", "1Y"]), "currency": "EUR"}
    return "GET /me/portfolio/history", await client.get("/me/portfolio/history", params=params, headers=person.headers)


async def transactions(client, person):
    return "GET /me/portfolio/transactions", await client.get("/me/portfolio/transactions", headers=person.headers)


async def notifications(client, person):
    return "GET /me/notifications", await client.get("/me/notifications", headers=person.headers)


async def alerts(client, person):
    return "GET /me/alerts", await client.get("/me/alerts", headers=person.headers)


async def buy(client, person):
    body = purchase(random.choice(person.coins[:12]), random.uniform(0, 30))
    return "POST /me/portfolio/transactions", await client.post("/me/portfolio/transactions", json=body, headers=person.headers)


async def star(client, person):
    coin_id = person.coins[-1]
    if person.starred:
        response = await client.delete(f"/me/watchlist/{coin_id}", headers=person.headers)
    else:
        response = await client.put(f"/me/watchlist/{coin_id}", headers=person.headers)
    person.starred = not person.starred
    return "PUT|DELETE /me/watchlist/{id}", response


async def alert_round_trip(client, person):
    """Make an alert and delete it (two requests; the delete's time is what's kept)."""
    created = await client.post("/me/alerts", json=far_alert(), headers=person.headers)
    if created.status_code != 201:
        return "POST+DELETE /me/alerts", created
    return "POST+DELETE /me/alerts", await client.delete(f"/me/alerts/{created.json()['id']}", headers=person.headers)


# (what, weight): how often each screen opens, roughly as the apps would.
MIX = [
    (market_list, 22), (quotes, 12), (chart, 16), (watchlist, 10), (portfolio, 12), (history, 6),
    (transactions, 5), (notifications, 6), (alerts, 5), (buy, 3), (star, 2), (alert_round_trip, 1),
]


# ====================================================================== one worker process


def worker(number: int, people: list[dict], rates: list[float], step_seconds: float, start_at: float, results) -> None:
    asyncio.run(drive(number, people, rates, step_seconds, start_at, results))


async def drive(number, people, rates, step_seconds, start_at, results) -> None:
    rng = random.Random(number)
    persons = [Person(data) for data in people]
    actions = [action for action, _ in MIX]
    weights = [weight for _, weight in MIX]
    limits = httpx.Limits(max_connections=400, max_keepalive_connections=400)
    async with httpx.AsyncClient(base_url=API, trust_env=False, timeout=10, limits=limits) as client:
        for step, rate in enumerate(rates):
            step_start = start_at + step * step_seconds
            latencies: dict[str, list[float]] = collections.defaultdict(list)
            statuses: collections.Counter = collections.Counter()
            in_flight: set[asyncio.Task] = set()
            overloaded = 0
            # Two checks on the measurement itself: how late THIS process sent
            # each request (its own lateness is counted as latency, so it must
            # stay small), and the worst latency of each second (a stall shows
            # up as a few bad seconds, a slow route as a steady level).
            send_lags: list[float] = []
            worst_by_second: dict[int, float] = {}

            async def one(action, person, due):
                send_lags.append(time.monotonic() - due)
                try:
                    route, response = await action(client, person)
                    status = response.status_code
                except httpx.HTTPError as error:
                    route, status = action.__name__, type(error).__name__
                latency = time.monotonic() - due  # from when it SHOULD have left
                latencies[route].append(latency)
                statuses[status] += 1
                second = int(due - step_start)
                worst_by_second[second] = max(worst_by_second.get(second, 0.0), latency)

            interval = 1 / rate
            due = step_start
            while due < step_start + step_seconds:
                delay = due - time.monotonic()
                if delay > 0:
                    await asyncio.sleep(delay)
                if len(in_flight) >= MAX_IN_FLIGHT:
                    overloaded += 1
                else:
                    action = rng.choices(actions, weights)[0]
                    task = asyncio.create_task(one(action, rng.choice(persons), due))
                    in_flight.add(task)
                    task.add_done_callback(in_flight.discard)
                due += interval
            if in_flight:
                await asyncio.wait(in_flight, timeout=15)
            # Whatever is still waiting after 15 s is a failure of THIS step:
            # cancel it and count it, so it can't land in the next step's
            # numbers or run into a closed client at the end.
            unfinished = list(in_flight)
            for task in unfinished:
                task.cancel()
            await asyncio.gather(*unfinished, return_exceptions=True)
            if unfinished:
                statuses["unfinished after 15 s"] += len(unfinished)
            results.put((number, step, dict(latencies), dict(statuses), overloaded, send_lags, worst_by_second))
            if step + 1 < len(rates):
                await asyncio.sleep(max(0.0, start_at + (step + 1) * step_seconds - time.monotonic()))


# ====================================================================== the report


def percentile(values: list[float], fraction: float) -> float:
    if not values:
        return float("nan")
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(fraction * len(ordered)))]


def report(step: int, rate: float, parts: list, step_seconds: float) -> tuple[float, float]:
    latencies = collections.defaultdict(list)
    statuses = collections.Counter()
    overloaded = 0
    send_lags = []
    worst_by_second = collections.defaultdict(float)
    for _, _, step_latencies, step_statuses, step_overloaded, step_lags, step_worst in parts:
        for route, values in step_latencies.items():
            latencies[route].extend(values)
        statuses.update(step_statuses)
        overloaded += step_overloaded
        send_lags.extend(step_lags)
        for second, worst in step_worst.items():
            worst_by_second[second] = max(worst_by_second[second], worst)
    everything = [value for values in latencies.values() for value in values]
    total = sum(statuses.values()) + overloaded
    errors = overloaded + sum(count for status, count in statuses.items() if not (isinstance(status, int) and status < 500))
    error_rate = errors / total if total else 1.0
    p99 = percentile(everything, 0.99)
    print(f"\n--- step {step + 1}: {rate:.0f} requests/s asked, {len(everything) / step_seconds:.0f}/s done ---")
    print(f"    all: p50 {percentile(everything, 0.5) * 1000:.1f} ms   p95 {percentile(everything, 0.95) * 1000:.1f} ms   "
          f"p99 {p99 * 1000:.1f} ms   max {max(everything, default=0) * 1000:.0f} ms   errors {error_rate:.2%}")
    print(f"    statuses: {dict(sorted(statuses.items(), key=str))}" + (f"   not sent (overloaded): {overloaded}" if overloaded else ""))
    print(f"    the load generator's own lateness: p99 {percentile(send_lags, 0.99) * 1000:.1f} ms, max {max(send_lags, default=0) * 1000:.0f} ms")
    timeline = " ".join(f"{worst_by_second[second] * 1000:.0f}" for second in sorted(worst_by_second))
    print(f"    worst latency of each second (ms): {timeline}")
    for route in sorted(latencies, key=lambda name: -percentile(latencies[name], 0.99)):
        values = latencies[route]
        print(f"    {route:34} n={len(values):6}  p50 {percentile(values, 0.5) * 1000:7.1f}  p99 {percentile(values, 0.99) * 1000:7.1f} ms")
    return error_rate, p99


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--people", type=int, default=400)
    parser.add_argument("--rates", default="100,200,400,800,1200,1600", help="requests per second, one step each")
    parser.add_argument("--step-seconds", type=float, default=30)
    parser.add_argument("--keep-people", action="store_true", help="don't delete the people at the end")
    parser.add_argument("--keep-going", action="store_true", help="run every step even after an unhealthy one")
    args = parser.parse_args()
    rates = [float(rate) for rate in args.rates.split(",")]
    run = secrets.token_hex(3)

    print(f"Making {args.people} people (run {run}) ...", flush=True)
    started = time.monotonic()
    people = asyncio.run(make_people(args.people, run))
    print(f"  done in {time.monotonic() - started:.1f} s (each: 5 stars, 3 purchases, 2 alerts)", flush=True)

    try:
        results = multiprocessing.Queue()
        start_at = time.monotonic() + 2
        processes = []
        for number in range(WORKERS):
            share = [rate / WORKERS for rate in rates]
            process = multiprocessing.Process(target=worker, args=(number, people, share, args.step_seconds, start_at, results))
            process.start()
            processes.append(process)

        print(f"Steps of {args.step_seconds:.0f} s: {', '.join(f'{rate:.0f}/s' for rate in rates)}", flush=True)
        capacity = None
        for step, rate in enumerate(rates):
            parts = [results.get(timeout=args.step_seconds + 60) for _ in range(WORKERS)]
            error_rate, p99 = report(step, rate, parts, args.step_seconds)
            print(f"    (at {datetime.now(UTC).strftime('%H:%M:%S')} UTC)", flush=True)
            if (error_rate > 0.01 or p99 > 1.0) and not args.keep_going:
                if capacity:
                    print(f"\nStopped: errors {error_rate:.2%}, p99 {p99 * 1000:.0f} ms. Capacity of this setup: the step before ({capacity:.0f}/s).")
                else:
                    print(f"\nStopped: errors {error_rate:.2%}, p99 {p99 * 1000:.0f} ms at the FIRST step: start lower.")
                break
            capacity = rate
        else:
            print(f"\nEvery step healthy: at least {capacity:.0f} requests/s.")
        for process in processes:
            process.terminate()
            process.join(timeout=5)
    finally:
        if not args.keep_people:
            print(f"Deleted {asyncio.run(delete_people(run))} load-test people (and their data).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
