"""
Phase 7B's live check: price alerts on the stream and as pushes, against the
real market, with the three real processes.

    MARKET_FEED=live .venv/bin/python -m app.ingester
    .venv/bin/uvicorn app.main:app --port 8016
    .venv/bin/python -m app.worker                  (PUSH_PROVIDER=log, or fcm)
    .venv/bin/python -m scripts.live_push [--wait 90] [--token <a real FCM token>]

Signs in as the demo account (DEMO_USER_PASSWORD, read from .env and never
printed) on a new installation, registers it with a push token (yours with
--token: the phone gets real notifications; otherwise a made-up one, which
the log sender accepts and real FCM refuses as dead), signs a WebSocket in,
and then, at live prices:

  1. alerts already met when made: POST -> the stream's alert, POST -> pushed
  2. three met at once: ONE summary push for the three
  3. repeating alerts a hair from the live price: for every real crossing,
     the exchange's time -> committed -> on the stream -> pushed
  4. every notification's outbox state
  5. logout: the device is gone, the next alert is SKIPPED, the stream signs out
It CHANGES the demo account and removes what it made at the end.
"""

import argparse
import asyncio
import json
import statistics
import time
import uuid
from datetime import datetime
from decimal import Decimal

import httpx
import websockets
from sqlalchemy import text

from app.core.database import SessionLocal
from scripts.live_portfolio import BASE, demo_password

WS_URL = "ws://127.0.0.1:8016/v1/ws"


def ms_text(samples: list[float]) -> str:
    if not samples:
        return "none"
    ordered = sorted(samples)
    return f"p50 {statistics.median(ordered):.0f} ms, max {ordered[-1]:.0f} ms ({len(ordered)})"


def parse(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


async def outbox(notification_ids: list[str]) -> dict[str, tuple]:
    """push_state, pushed_at, push_note, created_at per notification (read from the database)."""
    if not notification_ids:
        return {}
    async with SessionLocal() as db:
        rows = (await db.execute(
            text("SELECT id, push_state, pushed_at, push_note, created_at FROM notifications WHERE id = ANY(CAST(:ids AS uuid[]))"),
            {"ids": notification_ids},
        )).all()
    return {str(row.id): (row.push_state, row.pushed_at, row.push_note, row.created_at) for row in rows}


async def wait_pushed(notification_id: str, timeout: float = 15) -> tuple | None:
    deadline = time.perf_counter() + timeout
    while time.perf_counter() < deadline:
        state = (await outbox([notification_id])).get(notification_id)
        if state is not None and state[0] not in ("PENDING", "SENDING"):
            return state
        await asyncio.sleep(0.05)
    return None


class StreamReader:
    """A signed-in WebSocket; every alert with the wall-clock time it arrived."""

    def __init__(self):
        self.alerts: dict[str, tuple[float, dict]] = {}  # alert id -> (arrival epoch, notification)
        self.by_notification: dict[str, float] = {}
        self.other: list[dict] = []

    async def start(self, token: str) -> None:
        self.connection = await websockets.connect(WS_URL, open_timeout=5)
        hello = json.loads(await self.connection.recv())
        assert hello["type"] == "hello", hello
        await self.connection.send(json.dumps({"type": "auth", "token": token}))
        authed = json.loads(await self.connection.recv())
        assert authed["type"] == "authed" and authed["userId"], authed
        self.task = asyncio.create_task(self._read())

    async def _read(self) -> None:
        try:
            async for raw in self.connection:
                message = json.loads(raw)
                if message["type"] == "alert":
                    notification = message["notification"]
                    self.by_notification[notification["id"]] = time.time()
                    self.alerts[notification["alertId"]] = (time.time(), notification)
                elif message["type"] != "heartbeat":
                    self.other.append(message)
        except websockets.ConnectionClosed:
            pass

    async def wait_alert(self, alert_id: str, timeout: float = 10) -> tuple[float, dict] | None:
        deadline = time.perf_counter() + timeout
        while time.perf_counter() < deadline:
            if alert_id in self.alerts:
                return self.alerts[alert_id]
            await asyncio.sleep(0.01)
        return None

    async def sign_out(self) -> dict:
        await self.connection.send(json.dumps({"type": "auth", "token": None}))
        for _ in range(50):
            await asyncio.sleep(0.05)
            for message in self.other:
                if message["type"] == "authed":
                    return message
        return {}

    async def close(self) -> None:
        await self.connection.close()
        self.task.cancel()


async def main(wait_seconds: float, push_token: str | None) -> None:
    installation = str(uuid.uuid4())
    async with httpx.AsyncClient(base_url=BASE, timeout=20) as anon:
        tokens = (await anon.post(
            "/auth/login", data={"username": "demo@cryptotracker.app", "password": demo_password()},
            headers={"X-Installation-ID": installation},
        )).json()
        quotes = (await anon.get("/market/quotes")).json()["quotes"]
        fx = (await anon.get("/fx")).json()
    headers = {"Authorization": f"Bearer {tokens['access_token']}"}
    eur = Decimal(fx["rates"]["EUR"])
    by_coin = {quote["coinId"]: quote for quote in quotes}
    btc = Decimal(by_coin["bitcoin"]["price"])
    print(f"Bitcoin now ${btc}, EUR rate {eur}; installation {installation[:8]}…; token: {'yours' if push_token else 'made up'}")

    stream = StreamReader()
    await stream.start(tokens["access_token"])
    async with httpx.AsyncClient(base_url=BASE, timeout=20, headers=headers) as client:
        assert (await client.get("/me/alerts")).json()["alerts"] == [], "the demo account must have no alerts"
        token = push_token or ("live-check-" + uuid.uuid4().hex + uuid.uuid4().hex)
        device = await client.put(f"/me/devices/{installation}", json={"platform": "ANDROID", "pushToken": token, "appVersion": "live-check"})
        assert device.status_code == 200, device.text
        made = []
        notification_ids = []

        async def make(**body) -> dict:
            body = {"id": str(uuid.uuid4()), **body}
            response = await client.post("/me/alerts", json=body)
            assert response.status_code == 201, response.text
            made.append(body["id"])
            return response.json()

        def below_now(coin_id: str, fraction: str = "0.99", currency: str = "USD") -> str:
            price = Decimal(by_coin[coin_id]["price"]) * Decimal(fraction)
            if currency == "EUR":
                price = price * eur
            return str(price.quantize(Decimal("0.00000001")))

        print("\n1. ALREADY MET WHEN MADE: POST -> on the stream, POST -> pushed")
        to_stream = []
        to_push = []
        for label, body in (
            ("above $ 1 % below now", {"coinId": "bitcoin", "kind": "PRICE_ABOVE", "price": below_now("bitcoin"), "currency": "USD"}),
            ("above € 1 % below now", {"coinId": "bitcoin", "kind": "PRICE_ABOVE", "price": below_now("bitcoin", currency="EUR"), "currency": "EUR"}),
            ("ETH above $ 1 % below now", {"coinId": "ethereum", "kind": "PRICE_ABOVE", "price": below_now("ethereum"), "currency": "USD"}),
        ):
            posted = time.time()
            alert = await make(**body)
            arrived = await stream.wait_alert(alert["id"])
            if arrived is None:
                print(f"   {label}: NOT on the stream within 10 s")
                continue
            notification_ids.append(arrived[1]["id"])
            state = await wait_pushed(arrived[1]["id"])
            to_stream.append((arrived[0] - posted) * 1000)
            line = f"   {label}: stream {(arrived[0] - posted) * 1000:.0f} ms"
            if state is not None:
                to_push.append((state[1].timestamp() - posted) * 1000)
                line = line + f", {state[0]} {(state[1].timestamp() - posted) * 1000:.0f} ms ({state[2]})"
            print(line + f' -> "{arrived[1]["title"]}"')
            await asyncio.sleep(1.5)  # alone in its flush
        print(f"   POST -> stream {ms_text(to_stream)}; POST -> pushed {ms_text(to_push)}")

        print("\n2. THREE MET AT ONCE (one sync, one flush): ONE summary push")
        trio = []
        for coin_id in ("solana", "ripple", "dogecoin"):
            if coin_id in by_coin:
                trio.append(await make(coinId=coin_id, kind="PRICE_ABOVE", price=below_now(coin_id), currency="USD"))
        notes = []
        for alert in trio:
            arrived = await stream.wait_alert(alert["id"])
            if arrived is not None:
                notification_ids.append(arrived[1]["id"])
                state = await wait_pushed(arrived[1]["id"])
                notes.append(state[2] if state else "not pushed")
        print(f"   {len(notes)} on the stream; their push notes: {sorted(set(notes))}")

        print(f"\n3. REAL CROSSINGS (repeating alerts 0.005 % either side of the live price; waiting {wait_seconds:.0f} s)")
        crossing_ids = []
        for coin_id in ("bitcoin", "ethereum", "solana", "dogecoin", "ripple"):
            if coin_id not in by_coin:
                continue
            price = Decimal((await client.get(f"/market/coins/{coin_id}")).json().get("price") or by_coin[coin_id]["price"])
            step = price * Decimal("0.00005")
            for kind, target in (("PRICE_ABOVE", price + step), ("PRICE_BELOW", price - step)):
                alert = await make(coinId=coin_id, kind=kind, price=str(target.quantize(Decimal("0.00000001"))), currency="USD", repeat=True)
                crossing_ids.append(alert["id"])
        await asyncio.sleep(wait_seconds)
        await asyncio.sleep(2)  # the last pushes
        crossings = []
        for item in (await client.get("/me/notifications", params={"limit": 100})).json()["notifications"]:
            if item["alertId"] in crossing_ids:
                crossings.append(item)
                notification_ids.append(item["id"])
        states = await outbox([item["id"] for item in crossings])
        quoted_to_commit, commit_to_stream, quoted_to_stream, commit_to_push, quoted_to_push = [], [], [], [], []
        for item in crossings:
            quoted = parse(item["quotedAt"]).timestamp()
            committed = parse(item["createdAt"]).timestamp()
            quoted_to_commit.append((committed - quoted) * 1000)
            arrived = stream.by_notification.get(item["id"])
            if arrived is not None:
                commit_to_stream.append((arrived - committed) * 1000)
                quoted_to_stream.append((arrived - quoted) * 1000)
            state = states.get(item["id"])
            if state is not None and state[1] is not None:
                commit_to_push.append((state[1].timestamp() - committed) * 1000)
                quoted_to_push.append((state[1].timestamp() - quoted) * 1000)
        print(f"   {len(crossings)} firings from {len(crossing_ids)} repeating alerts; {len(commit_to_stream)} reached the stream")
        print(f"   exchange time -> committed:         {ms_text(quoted_to_commit)}")
        print(f"   committed     -> on the stream:     {ms_text(commit_to_stream)}")
        print(f"   committed     -> pushed (answered): {ms_text(commit_to_push)}")
        print(f"   exchange time -> on the stream:     {ms_text(quoted_to_stream)}")
        print(f"   exchange time -> pushed (answered): {ms_text(quoted_to_push)}")

        print("\n4. THE OUTBOX")
        final = await outbox(notification_ids)
        counts: dict[str, int] = {}
        for state in final.values():
            counts[state[0]] = counts.get(state[0], 0) + 1
        print(f"   {len(final)} notifications: {counts}")
        listed = (await client.get("/me/devices")).json()
        print(f"   the device still has a push token: {[d['hasPushToken'] for d in listed]}")

        print("\n5. LOGOUT")
        async with httpx.AsyncClient(base_url=BASE, timeout=20) as anon:
            await anon.post("/auth/logout", json={"refresh_token": tokens["refresh_token"]})
        print(f"   devices after logout: {(await client.get('/me/devices')).json()}")
        authed = await stream.sign_out()
        print(f"   the stream after auth null: {authed}")
        last = await make(coinId="bitcoin", kind="PRICE_ABOVE", price=below_now("bitcoin", "0.98"), currency="USD")
        await asyncio.sleep(3)
        page = (await client.get("/me/notifications", params={"limit": 100})).json()["notifications"]
        mine = [item for item in page if item["alertId"] == last["id"]]
        if mine:
            notification_ids.append(mine[0]["id"])
            state = await wait_pushed(mine[0]["id"])
            print(f"   an alert after logout: {state[0] if state else 'still pending'} ({state[2] if state else ''}); on the stream: {last['id'] in stream.alerts}")

        await stream.close()
        for alert_id in made:
            await client.delete(f"/me/alerts/{alert_id}")
    async with SessionLocal() as db:
        await db.execute(text("DELETE FROM notifications WHERE id = ANY(CAST(:ids AS uuid[]))"), {"ids": notification_ids})
        await db.commit()
    print(f"\nRemoved the {len(made)} alerts and their {len(notification_ids)} notifications.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--wait", type=float, default=90)
    parser.add_argument("--token", help="a real FCM registration token (from the app's debug log)")
    arguments = parser.parse_args()
    asyncio.run(main(arguments.wait, arguments.token))
