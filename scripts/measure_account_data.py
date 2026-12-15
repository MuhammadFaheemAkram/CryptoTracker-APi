"""
Phase 6A's live measurements: the watchlist, settings and FX over real HTTP.

    .venv/bin/python -m app.worker          (once: loads the FX rates)
    .venv/bin/uvicorn app.main:app --port 8016
    .venv/bin/python -m scripts.measure_account_data

Signs in as the demo account (DEMO_USER_PASSWORD, read from .env and never
printed), imports the 32 coins into its watchlist, times every endpoint,
drags from two "phones" at once, and compares our EUR price (USD × the
ECB rate) with Coinbase's own BTC-EUR market. It CHANGES the demo
account's watchlist and settings; clear them afterwards if you like:

    DELETE FROM watchlist_items WHERE user_id = (SELECT id FROM users WHERE email = 'demo@cryptotracker.app');
"""

import asyncio
import statistics
import time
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


async def timed(client, method, url, n=200, **kw):
    out = []
    last = None
    for _ in range(n):
        t = time.perf_counter()
        last = await client.request(method, url, **kw)
        out.append((time.perf_counter() - t) * 1000)
    return out, last


async def main():
    async with httpx.AsyncClient(base_url=BASE, timeout=10) as anon:
        token = (await anon.post("/auth/login", data={"username": "demo@cryptotracker.app", "password": demo_password()})).json()["access_token"]
    headers = {"Authorization": f"Bearer {token}"}
    async with httpx.AsyncClient(base_url=BASE, headers=headers, timeout=10) as me, httpx.AsyncClient(base_url=BASE, headers=headers, timeout=10) as tablet:
        coins = [c["id"] for c in (await me.get("/market/coins")).json()["coins"]]
        t = time.perf_counter()
        r = await me.post("/me/watchlist/import", json={"items": [{"coinId": c} for c in coins] + [{"coinId": "old-coin"}]})
        b = r.json()
        print(f"import 32: {r.status_code} in {(time.perf_counter() - t) * 1000:.1f} ms, imported {b['imported']}, skipped {b['skipped']}")
        r2 = (await me.post("/me/watchlist/import", json={"items": [{"coinId": c} for c in coins]})).json()
        print(f"import again: imported {r2['imported']}, alreadyThere {r2['alreadyThere']}")
        s, r = await timed(me, "GET", "/me/watchlist")
        print(f"GET watchlist (32): {pct(s)}, {len(r.content)} B")
        s, _ = await timed(me, "PUT", "/me/watchlist/bitcoin")
        print(f"PUT star (already starred, locks + reads): {pct(s)}")
        moves = []
        for i in range(200):
            mover = coins[1 + i % 30]
            after = coins[(i * 7) % 32]
            t = time.perf_counter()
            r = await me.post(f"/me/watchlist/{mover}/move", json={"afterCoinId": after if after != mover else None})
            moves.append((time.perf_counter() - t) * 1000)
            assert r.status_code == 200, r.text
        print(f"POST move: {pct(moves)}")
        # Two phones dragging at the same moment.
        results = await asyncio.gather(*[
            (me if i % 2 else tablet).post(f"/me/watchlist/{coins[i % 32]}/move", json={"afterCoinId": None}) for i in range(40)
        ])
        statuses = sorted(set(x.status_code for x in results))
        final = (await me.get("/me/watchlist")).json()
        print(f"40 concurrent moves from 2 phones: statuses {statuses}, list still has {final['count']} distinct coins: {len(set(i['coinId'] for i in final['items'])) == 32}")
        s, r = await timed(me, "PATCH", "/me/settings", json={"currency": "EUR"})
        print(f"PATCH settings: {pct(s)} -> {r.json()}")
        s, _ = await timed(me, "GET", "/me/settings")
        print(f"GET settings: {pct(s)}")
        s, r = await timed(me, "GET", "/fx")
        fx = r.json()
        print(f"GET /fx: {pct(s)}, {r.headers['cache-control']}, date {fx['date']}, stale {fx['stale']}, EUR {fx['rates'].get('EUR')}")
        s304, r304 = await timed(me, "GET", "/fx", headers={"If-None-Match": r.headers["etag"]})
        print(f"GET /fx 304: {pct(s304)} ({r304.status_code})")
        s, r = await timed(me, "GET", "/fx", params={"date": "2020-03-15"}, n=50)
        print(f"GET /fx?date=2020-03-15 (a Sunday): {r.json()['date']} EUR {r.json()['rates']['EUR']}, {r.headers['cache-control']}")
        # Our EUR price vs Coinbase's own BTC-EUR market.
        btc_usd = Decimal((await me.get("/market/coins/bitcoin")).json()["coin"]["quote"]["price"])
        async with httpx.AsyncClient(timeout=10, headers={"User-Agent": "cryptotracker-api/0.6"}) as ext:
            usd = Decimal((await ext.get("https://api.exchange.coinbase.com/products/BTC-USD/ticker")).json()["price"])
            eur = Decimal((await ext.get("https://api.exchange.coinbase.com/products/BTC-EUR/ticker")).json()["price"])
        ours = usd * Decimal(fx["rates"]["EUR"])
        print(f"BTC: Coinbase USD {usd}, EUR {eur}; ours = USD x ECB rate = {ours:.2f}; difference {(ours / eur - 1) * 100:.3f} %")
        print(f"(our API's BTC price, simulated market: {btc_usd})")


if __name__ == "__main__":
    asyncio.run(main())
