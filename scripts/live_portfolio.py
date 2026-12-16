"""
Phase 6B's live check: the portfolio over real HTTP, at live prices.

    MARKET_FEED=live .venv/bin/python -m app.ingester
    MARKET_FEED=live .venv/bin/python -m app.worker
    .venv/bin/uvicorn app.main:app --port 8016
    .venv/bin/python -m scripts.live_portfolio

Signs in as the demo account (DEMO_USER_PASSWORD, read from .env and never
printed) and needs its ledger EMPTY. Imports three holdings as a phone
would, adds a euro buy, retries a sale, makes two "phones" sell the same
coin at once, times the endpoints, and checks the euro value against the
public quotes × GET /v1/fx. It CHANGES the demo account; clear it after:

    DELETE FROM portfolio_transactions WHERE user_id = (SELECT id FROM users WHERE email = 'demo@cryptotracker.app');
"""

import asyncio
import statistics
import time
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import httpx

from app.core.config import PROJECT_ROOT

BASE = "http://127.0.0.1:8016/v1"


def demo_password() -> str:
    for line in open(PROJECT_ROOT / ".env", encoding="utf-8"):
        if line.startswith("DEMO_USER_PASSWORD="):
            return line.split("=", 1)[1].strip().strip('"').strip("'")
    raise SystemExit("no DEMO_USER_PASSWORD")


def pct(samples):
    s = sorted(samples)
    return f"p50 {statistics.median(s):.2f} ms, p99 {s[min(len(s) - 1, int(len(s) * 0.99))]:.2f} ms"


async def timed(client, method, url, n=100, **kw):
    out, last = [], None
    for _ in range(n):
        t = time.perf_counter()
        last = await client.request(method, url, **kw)
        out.append((time.perf_counter() - t) * 1000)
    return out, last


def at(days=0, hours=0):
    return (datetime.now(UTC) - timedelta(days=days, hours=hours)).isoformat()


async def main():
    async with httpx.AsyncClient(base_url=BASE, timeout=20) as anon:
        token = (await anon.post("/auth/login", data={"username": "demo@cryptotracker.app", "password": demo_password()})).json()["access_token"]
    headers = {"Authorization": f"Bearer {token}"}
    async with httpx.AsyncClient(base_url=BASE, headers=headers, timeout=20) as me, httpx.AsyncClient(base_url=BASE, headers=headers, timeout=20) as tablet:
        assert (await me.get("/me/portfolio/transactions")).json()["items"] == [], "demo ledger not empty"
        # 1. The phone's holdings at first sign-in (dollar prices, as the apps stored them).
        holdings = [
            {"id": str(uuid.uuid4()), "coinId": "bitcoin", "amount": "0.15", "buyPrice": "38000", "addedAt": at(days=200)},
            {"id": str(uuid.uuid4()), "coinId": "ethereum", "amount": "2.5", "buyPrice": "2100", "addedAt": at(days=120)},
            {"id": str(uuid.uuid4()), "coinId": "solana", "amount": "40", "buyPrice": "95", "addedAt": at(days=30)},
        ]
        t = time.perf_counter()
        first = (await me.post("/me/portfolio/import", json={"items": holdings})).json()
        print(f"import 3 holdings: {first} in {(time.perf_counter() - t) * 1000:.1f} ms")
        print(f"import again: {(await me.post('/me/portfolio/import', json={'items': holdings})).json()}")
        # 2. A euro purchase an hour ago: before ~15:00 UTC its day's rate isn't out yet (provisional).
        euro = (await me.post("/me/portfolio/transactions", json={
            "id": str(uuid.uuid4()), "coinId": "bitcoin", "type": "BUY", "amount": "0.05", "price": "41000", "fee": "4.1",
            "currency": "EUR", "executedAt": at(hours=1),
        })).json()
        state = "provisional until that day's rate is published" if euro["rateDate"] < euro["executedAt"][:10] else "final"
        print(f"EUR buy now: usdRate {euro['usdRate']} from {euro['rateDate']} (executed {euro['executedAt'][:10]} UTC): {state}")
        body = {"id": str(uuid.uuid4()), "coinId": "ethereum", "type": "SELL", "amount": "1", "price": "3400", "fee": "2",
                "currency": "USD", "executedAt": at(days=10)}
        r1 = await me.post("/me/portfolio/transactions", json=body)
        r2 = await me.post("/me/portfolio/transactions", json=body)
        print(f"a retried sale: {r1.status_code} then {r2.status_code}, same body: {r1.json() == r2.json()}")
        # 3. Two phones selling 1 ETH each, 1.5 held, at the same instant.
        results = await asyncio.gather(*[
            phone.post("/me/portfolio/transactions", json={"id": str(uuid.uuid4()), "coinId": "ethereum", "type": "SELL",
                                                          "amount": "1", "price": "3500", "currency": "USD", "executedAt": at(hours=2)})
            for phone in (me, tablet)
        ])
        print(f"two phones sell 1 ETH each, 1.5 held: {sorted(r.status_code for r in results)}; {[r.json().get('code') for r in results if r.status_code != 201]}")
        sold_out = await me.post("/me/portfolio/transactions", json={"id": str(uuid.uuid4()), "coinId": "solana", "type": "SELL",
                                                                       "amount": "40", "price": "140", "fee": "1", "currency": "USD", "executedAt": at(days=1)})
        print(f"sell all solana: {sold_out.status_code}")
        # 4. Timings.
        s, r = await timed(me, "GET", "/me/portfolio", params={"currency": "USD"})
        print(f"GET /me/portfolio USD (7 tx): {pct(s)}")
        s, r = await timed(me, "GET", "/me/portfolio", params={"currency": "EUR"})
        p = r.json()
        print(f"GET /me/portfolio EUR: {pct(s)}; value {p['value']} EUR, cost {p['costBasis']}, unrealized {p['unrealizedPnl']} ({p['unrealizedPnlPct']} %), realized {p['realizedPnl']}, complete {p['complete']}")
        for item in p["positions"]:
            print(f"   {item['coinId']:9} amount {item['amount']:>6} avg {item['averageCost']} value {item['value']} realized {item['realizedPnl']} alloc {item['allocationPct']}")
        # 5. Cross-check the euro value against the public quotes and rates.
        quotes = (await me.get("/market/quotes")).json()["quotes"]
        eur = Decimal((await me.get("/fx")).json()["rates"]["EUR"])
        p = (await me.get("/me/portfolio", params={"currency": "EUR"})).json()
        mine = Decimal(0)
        for item in p["positions"]:
            q = next(q for q in quotes if q["coinId"] == item["coinId"])
            mine += Decimal(item["amount"]) * Decimal(q["price"]) * eur
        print(f"cross-check: portfolio {p['value']} EUR vs quotes × /fx {mine:.2f} EUR ({(Decimal(p['value']) / mine - 1) * 100:.4f} % apart, prices tick in between)")
        s, r = await timed(me, "GET", "/me/portfolio/transactions", params={"limit": 50})
        print(f"GET transactions: {pct(s)}, {len(r.json()['items'])} items")
        for range_name in ("7D", "1Y", "ALL"):
            t = time.perf_counter()
            h = await me.get("/me/portfolio/history", params={"range": range_name, "currency": "EUR"})
            built = (time.perf_counter() - t) * 1000
            s, _ = await timed(me, "GET", "/me/portfolio/history", n=50, params={"range": range_name, "currency": "EUR"})
            body = h.json()
            print(f"history {range_name}: built {built:.1f} ms, cached {pct(s)}, {len(body['points'])} points, last {body['points'][-1] if body['points'] else None}, missing {body['missingPrices']}")
        # A write rebuilds it.
        await me.post("/me/portfolio/transactions", json={"id": str(uuid.uuid4()), "coinId": "bitcoin", "type": "TRANSFER_IN",
                                                           "amount": "0.01", "price": "0", "currency": "USD", "executedAt": at(days=5)})
        t = time.perf_counter()
        h = (await me.get("/me/portfolio/history", params={"range": "7D", "currency": "EUR"})).json()
        print(f"after a write, 7D rebuilt in {(time.perf_counter() - t) * 1000:.1f} ms, last {h['points'][-1]}")


if __name__ == "__main__":
    asyncio.run(main())
