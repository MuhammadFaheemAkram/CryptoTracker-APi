"""
Phase 7A's live check: price alerts against the real market.

    MARKET_FEED=live .venv/bin/python -m app.ingester
    .venv/bin/uvicorn app.main:app --port 8016
    .venv/bin/python -m scripts.live_alerts [--wait 90]

Signs in as the demo account (DEMO_USER_PASSWORD, read from .env and never
printed); its alerts must be EMPTY. Then, over real HTTP, at live prices:

  1. alerts already met when made (USD and EUR, a 24 h change): how long
     from the POST until the notification exists (the ingester's sync + flush)
  2. alerts that must NOT fire (20 % away)
  3. repeating alerts a hair above and below the live price of the busiest
     coins: real crossings while we wait; from the exchange's time of the
     price to the committed notification
  4. each fired one-time alert fired exactly once
  5. pause / resume / delete, and the notification list
It CHANGES the demo account and removes what it made at the end.
"""

import argparse
import asyncio
import statistics
import time
import uuid
from datetime import datetime
from decimal import Decimal

import httpx

from scripts.live_portfolio import BASE, demo_password


def ms_text(samples: list[float]) -> str:
    if not samples:
        return "none"
    ordered = sorted(samples)
    return f"p50 {statistics.median(ordered):.0f} ms, max {ordered[-1]:.0f} ms ({len(ordered)})"


def parse(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


async def notifications(client) -> list[dict]:
    return (await client.get("/me/notifications", params={"limit": 100})).json()["notifications"]


async def wait_for(client, alert_id: str, timeout: float) -> dict | None:
    deadline = time.perf_counter() + timeout
    while time.perf_counter() < deadline:
        for item in await notifications(client):
            if item["alertId"] == alert_id:
                return item
        await asyncio.sleep(0.05)
    return None


async def main(wait_seconds: float) -> None:
    async with httpx.AsyncClient(base_url=BASE, timeout=20) as anon:
        token = (await anon.post("/auth/login", data={"username": "demo@cryptotracker.app", "password": demo_password()})).json()["access_token"]
        quotes = (await anon.get("/market/quotes")).json()["quotes"]
        fx = (await anon.get("/fx")).json()
    headers = {"Authorization": f"Bearer {token}"}
    eur = Decimal(fx["rates"]["EUR"])
    by_coin = {}
    for quote in quotes:
        by_coin[quote["coinId"]] = quote
    btc = Decimal(by_coin["bitcoin"]["price"])
    change = by_coin["bitcoin"]["change24hPct"]
    print(f"Bitcoin now ${btc} ({change:+.2f}% in 24 h), EUR rate {eur}")

    async with httpx.AsyncClient(base_url=BASE, timeout=20, headers=headers) as client:
        assert (await client.get("/me/alerts")).json()["alerts"] == [], "the demo account must have no alerts"
        made = []

        async def make(**body) -> dict:
            body = {"id": str(uuid.uuid4()), **body}
            response = await client.post("/me/alerts", json=body)
            assert response.status_code == 201, response.text
            made.append(body["id"])
            return response.json()

        print("\n1. ALREADY MET WHEN MADE (fires within the ingester's next sync + flush)")
        met = [
            ("above $ (1 % below now)", {"coinId": "bitcoin", "kind": "PRICE_ABOVE", "price": str((btc * Decimal("0.99")).quantize(Decimal("0.01"))), "currency": "USD"}),
            ("above € (1 % below now)", {"coinId": "bitcoin", "kind": "PRICE_ABOVE", "price": str((btc * eur * Decimal("0.99")).quantize(Decimal("0.01"))), "currency": "EUR"}),
        ]
        if abs(change) >= 0.02:
            kind = "CHANGE_UP" if change > 0 else "CHANGE_DOWN"
            met.append((f"24 h {kind} {abs(change) / 2:.2f}%", {"coinId": "bitcoin", "kind": kind, "percent": round(abs(change) / 2, 2)}))
        delays = []
        fired_ids = []
        for label, body in met:
            started = time.perf_counter()
            alert = await make(**body)
            found = await wait_for(client, alert["id"], 10)
            if found is None:
                print(f"   {label}: NOT FIRED within 10 s")
                continue
            delay = (time.perf_counter() - started) * 1000
            delays.append(delay)
            fired_ids.append(alert["id"])
            print(f"   {label}: {delay:.0f} ms -> \"{found['title']}\" / \"{found['body']}\"")
        print(f"   POST -> notification: {ms_text(delays)}")

        print("\n2. FAR AWAY (must not fire)")
        quiet = [
            await make(coinId="bitcoin", kind="PRICE_BELOW", price=str((btc * Decimal("0.8")).quantize(Decimal("0.01"))), currency="USD"),
            await make(coinId="bitcoin", kind="PRICE_ABOVE", price=str((btc * Decimal("1.2")).quantize(Decimal("0.01"))), currency="USD"),
        ]

        print(f"\n3. REAL CROSSINGS (repeating alerts 0.005 % either side of the live price; waiting {wait_seconds:.0f} s)")
        crossing_ids = []
        for coin_id in ("bitcoin", "ethereum", "solana", "dogecoin", "ripple"):
            quote = by_coin.get(coin_id)
            if quote is None:
                continue
            fresh = (await client.get(f"/market/coins/{coin_id}")).json()
            price = Decimal(fresh.get("price") or quote["price"])
            step = price * Decimal("0.00005")
            for kind, target in (("PRICE_ABOVE", price + step), ("PRICE_BELOW", price - step)):
                alert = await make(coinId=coin_id, kind=kind, price=str(target.quantize(Decimal("0.00000001"))), currency="USD", repeat=True)
                crossing_ids.append(alert["id"])
        await asyncio.sleep(wait_seconds)
        exchange_to_commit = []
        crossing_count = 0
        for item in await notifications(client):
            if item["alertId"] in crossing_ids:
                crossing_count = crossing_count + 1
                exchange_to_commit.append((parse(item["createdAt"]) - parse(item["quotedAt"])).total_seconds() * 1000)
        print(f"   {crossing_count} firings from {len(crossing_ids)} repeating alerts")
        print(f"   the exchange's time of the price -> notification committed: {ms_text(exchange_to_commit)}")
        alerts = {a["id"]: a for a in (await client.get("/me/alerts")).json()["alerts"]}
        counts = sorted(alerts[i]["triggerCount"] for i in crossing_ids)
        print(f"   trigger counts per repeating alert: {counts}")

        print("\n4. EXACTLY ONCE")
        all_notes = await notifications(client)
        per_alert = {}
        for item in all_notes:
            per_alert[item["alertId"]] = per_alert.get(item["alertId"], 0) + 1
        once = all(per_alert.get(i) == 1 and alerts[i]["triggerCount"] == 1 and alerts[i]["status"] == "TRIGGERED" for i in fired_ids)
        print(f"   one-time alerts that fired: {len(fired_ids)}, each exactly once: {once}")
        far = all(alerts[a["id"]]["triggerCount"] == 0 and per_alert.get(a["id"]) is None for a in quiet)
        print(f"   the far-away ones untouched: {far}")
        repeat_match = all(per_alert.get(i, 0) == alerts[i]["triggerCount"] for i in crossing_ids)
        print(f"   repeating alerts: notifications == trigger counts: {repeat_match}")

        print("\n5. PAUSE / RESUME / DELETE, AND THE LIST")
        paused = (await client.patch(f"/me/alerts/{quiet[0]['id']}", json={"status": "PAUSED"})).json()
        resumed = (await client.patch(f"/me/alerts/{quiet[0]['id']}", json={"status": "ACTIVE"})).json()
        print(f"   pause -> {paused['status']}, resume -> {resumed['status']} armed={resumed['armed']}")
        timings = []
        for _ in range(50):
            t0 = time.perf_counter()
            await client.get("/me/alerts")
            timings.append((time.perf_counter() - t0) * 1000)
        print(f"   GET /me/alerts ({len(alerts)} alerts): {ms_text(timings)}")
        timings = []
        for _ in range(50):
            t0 = time.perf_counter()
            page = (await client.get("/me/notifications")).json()
            timings.append((time.perf_counter() - t0) * 1000)
        print(f"   GET /me/notifications ({len(page['notifications'])} shown, {page['unreadCount']} unread): {ms_text(timings)}")
        print(f"   read-all: {(await client.post('/me/notifications/read-all')).json()}")

        for alert_id in made:
            assert (await client.delete(f"/me/alerts/{alert_id}")).status_code == 204
        print(f"\nRemoved the {len(made)} alerts (their notifications stay: clear them with SQL).")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--wait", type=float, default=90)
    arguments = parser.parse_args()
    asyncio.run(main(arguments.wait))
