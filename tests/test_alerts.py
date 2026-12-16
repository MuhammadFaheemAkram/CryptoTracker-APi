"""
Price alerts (Phase 7A): the API (create, edit, pause, delete,
notifications), and the engine in the leader (app/ingester/alerts.py)
against the real test PostgreSQL: fires once, never from stale or seed
prices, re-arms past the margin, and loses every race it should lose.
"""

import asyncio
import uuid
from collections.abc import AsyncIterator
from datetime import timedelta
from decimal import Decimal

import pytest
from sqlalchemy import func, select

from app.core import clock
from app.core.config import settings
from app.ingester.alert_store import FireRequest, fire
import app.ingester.alerts as alerts_module
from app.ingester.alerts import AlertWatcher
from app.ingester.engine import MarketEngine
from app.market.state import LiveQuote
from app.market.ticks import Tick
from app.models import FxRate, Notification, PriceAlert, UserSettings
from tests.conftest import API, FROZEN_NOW, TestSessionLocal, bearer, create_user, login, make_client, test_engine


def new_alert(kind: str = "PRICE_ABOVE", coin_id: str = "bitcoin", **fields) -> dict:
    body = {"id": str(uuid.uuid4()), "coinId": coin_id, "kind": kind}
    if kind.startswith("PRICE") and "price" not in fields:
        fields["price"] = "105"
        fields.setdefault("currency", "USD")
    if kind.startswith("CHANGE") and "percent" not in fields:
        fields["percent"] = 5
    body.update(fields)
    return body


async def create(client, **fields) -> dict:
    response = await client.post(f"{API}/me/alerts", json=new_alert(**fields))
    assert response.status_code == 201, response.text
    return response.json()


async def stored(alert_id: str) -> PriceAlert:
    async with TestSessionLocal() as session:
        return await session.get(PriceAlert, uuid.UUID(alert_id))


async def notifications() -> list[Notification]:
    async with TestSessionLocal() as session:
        return list(await session.scalars(select(Notification).order_by(Notification.created_at, Notification.title)))


async def other_client():
    await create_user("omar@example.com")
    tokens = await login(make_client(), "omar@example.com")
    return make_client(bearer(tokens))


# ------------------------------------------------------------------ the API


async def test_create_then_a_retry_is_the_same_alert_and_another_body_is_a_conflict(user_client, market):
    body = new_alert(price="65000.50")
    first = await user_client.post(f"{API}/me/alerts", json=body)
    assert first.status_code == 201
    created = first.json()
    assert created["price"] == "65000.5" and created["currency"] == "USD" and created["percent"] is None
    assert created["status"] == "ACTIVE" and created["armed"] is True and created["triggerCount"] == 0
    again = await user_client.post(f"{API}/me/alerts", json=body)
    assert again.status_code == 200 and again.json() == created
    changed = await user_client.post(f"{API}/me/alerts", json={**body, "price": "70000"})
    assert changed.status_code == 409 and changed.json()["code"] == "ALERT_ID_TAKEN"
    async with await other_client() as omar:
        theirs = await omar.post(f"{API}/me/alerts", json=body)
    assert theirs.status_code == 409


@pytest.mark.parametrize(
    "fields",
    [
        {"kind": "PRICE_ABOVE", "price": None},
        {"kind": "PRICE_ABOVE", "price": "0"},
        {"kind": "PRICE_ABOVE", "price": 65000},  # money as a JSON number
        {"kind": "PRICE_BELOW", "price": "1", "percent": 5},
        {"kind": "CHANGE_UP", "percent": "5"},  # a percentage as text
        {"kind": "CHANGE_UP", "percent": 0},
        {"kind": "CHANGE_UP", "percent": 1000.01},
        {"kind": "CHANGE_DOWN", "percent": 99.5},
        {"kind": "CHANGE_DOWN", "percent": 5, "currency": "EUR"},
        {"kind": "SOMETIMES"},
    ],
)
async def test_a_target_must_match_its_kind(user_client, market, fields):
    body = {"id": str(uuid.uuid4()), "coinId": "bitcoin", **fields}
    response = await user_client.post(f"{API}/me/alerts", json=body)
    assert response.status_code == 422, response.text


async def test_an_unknown_coin_is_refused_and_a_price_defaults_to_your_currency(user_client, market):
    unknown = await user_client.post(f"{API}/me/alerts", json=new_alert(coin_id="no-such-coin"))
    assert unknown.status_code == 422
    await user_client.patch(f"{API}/me/settings", json={"currency": "EUR"})
    created = await create(user_client, price="60000", currency=None)
    assert created["currency"] == "EUR"
    change = await create(user_client, kind="CHANGE_DOWN", percent=7.255)
    assert change["percent"] == 7.26 and change["currency"] is None  # 2 decimals, half to even


async def test_the_limit_counts_every_alert(user_client, market, monkeypatch):
    monkeypatch.setattr(settings, "alerts_max_per_user", 2)
    await create(user_client)
    await create(user_client)
    third = await user_client.post(f"{API}/me/alerts", json=new_alert())
    assert third.status_code == 422 and third.json()["code"] == "ALERTS_FULL"


async def test_the_list_is_newest_first_and_private(user_client, market, frozen_clock):
    first = await create(user_client)
    frozen_clock.set("2026-12-13T12:01:00Z")
    second = await create(user_client, kind="CHANGE_UP")
    listed = (await user_client.get(f"{API}/me/alerts")).json()
    assert [a["id"] for a in listed["alerts"]] == [second["id"], first["id"]]
    assert listed["limit"] == settings.alerts_max_per_user
    async with await other_client() as omar:
        assert (await omar.get(f"{API}/me/alerts")).json()["alerts"] == []
        assert (await omar.get(f"{API}/me/alerts/{first['id']}")).status_code == 404
        assert (await omar.patch(f"{API}/me/alerts/{first['id']}", json={"status": "PAUSED"})).status_code == 404
        assert (await omar.delete(f"{API}/me/alerts/{first['id']}")).status_code == 204  # says nothing
    assert (await stored(first["id"])) is not None


async def test_edits_arm_again_and_bump_the_version(user_client, market):
    created = await create(user_client, price="105", repeat=True)
    alert_id = created["id"]
    path = f"{API}/me/alerts/{alert_id}"

    same = await user_client.patch(path, json={"price": "105"})  # nothing changed
    assert same.status_code == 200 and (await stored(alert_id)).version == 1

    paused = (await user_client.patch(path, json={"status": "PAUSED"})).json()
    assert paused["status"] == "PAUSED" and (await stored(alert_id)).version == 2
    resumed = (await user_client.patch(path, json={"status": "ACTIVE"})).json()
    assert resumed["status"] == "ACTIVE" and resumed["armed"] is True

    async with TestSessionLocal() as session:  # as if it had fired and waits to re-arm
        row = await session.get(PriceAlert, uuid.UUID(alert_id))
        row.armed = False
        await session.commit()
    still_waiting = (await user_client.patch(path, json={"status": "ACTIVE"})).json()
    assert still_waiting["armed"] is False  # "resume" doesn't skip the margin
    one_time = (await user_client.patch(path, json={"repeat": False})).json()
    assert one_time["status"] == "TRIGGERED"  # a one-time alert that has fired: done
    new_target = (await user_client.patch(path, json={"price": "120"})).json()
    assert new_target["status"] == "ACTIVE" and new_target["armed"] is True and new_target["price"] == "120"

    wrong_field = await user_client.patch(path, json={"percent": 5})
    assert wrong_field.status_code == 422
    null = await user_client.patch(path, json={"price": None})
    assert null.status_code == 422
    kind = await user_client.patch(path, json={"kind": "PRICE_BELOW"})
    assert kind.status_code == 422  # the kind can't change: delete and create


async def test_delete_is_idempotent_and_keeps_the_notifications(user_client, market):
    created = await create(user_client)
    await fire_directly(created["id"])
    path = f"{API}/me/alerts/{created['id']}"
    assert (await user_client.delete(path)).status_code == 204
    assert (await user_client.delete(path)).status_code == 204
    assert (await user_client.get(path)).status_code == 404
    kept = await notifications()
    assert len(kept) == 1 and kept[0].alert_id is None


async def test_notifications_page_count_and_read(user_client, market, frozen_clock):
    created = await create(user_client, repeat=True)
    for second in range(5):
        frozen_clock.set(f"2026-12-13T12:01:0{second}Z")
        await fire_directly(created["id"])
        async with TestSessionLocal() as session:  # re-armed, as the engine would
            row = await session.get(PriceAlert, uuid.UUID(created["id"]))
            row.armed = True
            row.version = row.version + 1
            await session.commit()
    page = (await user_client.get(f"{API}/me/notifications?limit=2")).json()
    assert page["unreadCount"] == 5 and len(page["notifications"]) == 2
    seen = [n["id"] for n in page["notifications"]]
    while page["nextCursor"] is not None:
        page = (await user_client.get(f"{API}/me/notifications?limit=2&cursor={page['nextCursor']}")).json()
        assert len(page["notifications"]) <= 2
        seen.extend(n["id"] for n in page["notifications"])
    assert len(seen) == 5 and len(set(seen)) == 5
    first = (await user_client.get(f"{API}/me/notifications")).json()["notifications"][0]
    assert first["title"] == "Bitcoin above $105" and first["data"]["coinId"] == "bitcoin"
    read = await user_client.post(f"{API}/me/notifications/{first['id']}/read")
    assert read.status_code == 200 and read.json()["readAt"] is not None
    assert (await user_client.get(f"{API}/me/notifications")).json()["unreadCount"] == 4
    assert (await user_client.post(f"{API}/me/notifications/read-all")).json() == {"marked": 4}
    async with await other_client() as omar:
        assert (await omar.get(f"{API}/me/notifications")).json()["notifications"] == []
        assert (await omar.post(f"{API}/me/notifications/{first['id']}/read")).status_code == 404
    bad = await user_client.get(f"{API}/me/notifications?cursor=nonsense")
    assert bad.status_code == 422


class PlainConnection:
    """The leader's fetch_all() on an ordinary test connection (no lock: an engine may hold it)."""

    async def fetch_all(self, statement, parameters=None) -> list:
        async with test_engine.begin() as connection:
            result = await connection.execute(statement, parameters)
            return list(result.all())


async def fire_directly(alert_id: str) -> None:
    """One firing through the real statement, outside any engine."""
    from app.domain.alert_book import Firing
    from app.domain.alert_messages import alert_message
    from app.ingester.alert_store import load_alerts

    runner = PlainConnection()
    for watched in await load_alerts(runner):
        if str(watched.id) != alert_id:
            continue
        title, body, data = alert_message(Firing(watched, Decimal(106)), Decimal(106), 1.0)
        request = FireRequest(watched, Decimal(106), uuid.uuid4(), title, body, data, clock.utc_now())
        assert len(await fire(runner, [request], clock.utc_now())) == 1


# ------------------------------------------------------------------ the engine


class QuietFeed:
    name = "quiet"

    async def ticks(self) -> AsyncIterator[Tick]:
        await asyncio.Event().wait()
        yield  # pragma: no cover


class Rig:
    """A leader with an alert watcher; prices go straight into its market state."""

    def __init__(self, lock, redis):
        self.watcher = AlertWatcher(lock, now=lambda: clock.utc_now(), sync_seconds=0, reload_seconds=3600)
        self.engine = MarketEngine(
            lock, redis, lambda catalogue, state: QuietFeed(), 0.05, 0.1, 0.05, alerts=self.watcher,
        )
        self._step = 0

    async def start(self) -> None:
        await self.engine.start()

    def price(self, coin_id: str, price: str, open_24h: str | None = None) -> None:
        """A Coinbase price, a moment later than the last one (fresh, real)."""
        self._step = self._step + 1
        moment = FROZEN_NOW + timedelta(milliseconds=10 * self._step)
        opening = Decimal(open_24h) if open_24h is not None else None
        self.engine.state.apply(Tick(coin_id, Decimal(price), moment, "coinbase", opening), clock.utc_now())

    async def flush(self) -> tuple[int, int]:
        return await self.watcher.flush()

    async def sync(self) -> int:
        return await self.watcher.sync()


@pytest.fixture
async def rig(make_lock, market, redis):
    lock = make_lock()
    await lock.acquire()
    return Rig(lock, redis)


async def test_an_alert_fires_once_when_the_price_reaches_it(user_client, rig):
    created = await create(user_client, price="105")
    await rig.start()
    rig.price("bitcoin", "100")
    rig.price("bitcoin", "104.99")
    assert await rig.flush() == (0, 0)
    rig.price("bitcoin", "105")
    rig.price("bitcoin", "106")
    assert await rig.flush() == (1, 0)
    row = await stored(created["id"])
    assert (row.status, row.armed, row.version, row.trigger_count, row.last_triggered_value) == ("TRIGGERED", False, 2, 1, Decimal(105))
    [notification] = await notifications()
    assert notification.title == "Bitcoin above $105"
    assert notification.body.startswith("BTC is at $105.00")
    assert notification.quoted_at == FROZEN_NOW + timedelta(milliseconds=30)
    rig.price("bitcoin", "107")
    await rig.sync()
    assert await rig.flush() == (0, 0)
    assert len(await notifications()) == 1


async def test_a_jump_over_several_alerts_fires_them_all_in_one_statement(user_client, rig, monkeypatch):
    for target in ["101", "102", "103"]:
        await create(user_client, price=target)
    await create(user_client, kind="PRICE_BELOW", price="90")
    await rig.start()
    rig.price("bitcoin", "100")
    rig.price("bitcoin", "104")
    statements = []
    real_fire = alerts_module.fire

    async def counting_fire(lock, requests, now, *rest):
        statements.append(len(requests))
        return await real_fire(lock, requests, now, *rest)

    monkeypatch.setattr(alerts_module, "fire", counting_fire)
    assert await rig.flush() == (3, 0)
    assert statements == [3]  # one statement for the three
    titles = sorted(n.title for n in await notifications())
    assert titles == ["Bitcoin above $101", "Bitcoin above $102", "Bitcoin above $103"]


async def test_an_alert_edited_between_the_price_and_the_write_does_not_fire(user_client, rig):
    created = await create(user_client, price="105")
    await rig.start()
    rig.price("bitcoin", "102")
    rig.price("bitcoin", "105.5")  # decided in memory...
    await user_client.patch(f"{API}/me/alerts/{created['id']}", json={"price": "110"})  # ...and the person moved it
    assert await rig.flush() == (0, 0)
    assert rig.watcher.refused == 1
    assert await notifications() == []
    await rig.sync()  # the new target arrives
    rig.price("bitcoin", "109")
    assert await rig.flush() == (0, 0)
    rig.price("bitcoin", "110")
    assert await rig.flush() == (1, 0)
    assert (await notifications())[0].title == "Bitcoin above $110"


async def test_a_deleted_alert_is_forgotten_at_its_first_crossing(user_client, rig):
    created = await create(user_client, price="105")
    await rig.start()
    await user_client.delete(f"{API}/me/alerts/{created['id']}")
    await rig.sync()  # a delete can't be seen by the sync: the book still holds it
    assert len(rig.watcher.book) == 1
    rig.price("bitcoin", "102")
    rig.price("bitcoin", "105")
    assert await rig.flush() == (0, 0)
    assert len(rig.watcher.book) == 0 and await notifications() == []


async def test_paused_alerts_wait_and_resume_at_the_current_fresh_price(user_client, rig):
    created = await create(user_client, price="105")
    path = f"{API}/me/alerts/{created['id']}"
    await user_client.patch(path, json={"status": "PAUSED"})
    await rig.start()
    rig.price("bitcoin", "102")
    rig.price("bitcoin", "105")
    assert await rig.flush() == (0, 0)
    await user_client.patch(path, json={"status": "ACTIVE"})
    await rig.sync()  # resumed while Bitcoin is above: checked against the price now
    assert await rig.flush() == (1, 0)


async def test_an_alert_made_while_already_met_fires_within_a_sync(user_client, rig):
    await rig.start()
    rig.price("bitcoin", "100")
    rig.price("bitcoin", "102")
    await create(user_client, kind="PRICE_BELOW", price="103")
    assert await rig.sync() == 1
    assert await rig.flush() == (1, 0)


async def test_seed_and_stale_prices_never_fire(user_client, rig):
    await rig.start()
    await create(user_client, kind="PRICE_BELOW", price="1000000000")  # met by any price at all
    assert await rig.sync() == 1  # checked at once against bitcoin's price now: the SEED's,
    assert await rig.flush() == (0, 0)  # "fresh" by the clock, but the apps' bundled number
    old = LiveQuote("bitcoin", Decimal(5), 0.0, "coinbase", FROZEN_NOW - timedelta(minutes=5), FROZEN_NOW)
    rig.watcher.on_quote(old)  # arrived 5 minutes late (an exchange replaying after a reconnect)
    assert rig.watcher.skipped_stale == 1
    assert await rig.flush() == (0, 0)
    rig.price("bitcoin", "100")  # the first fresh price
    assert await rig.flush() == (1, 0)


async def test_a_euro_alert_is_judged_at_todays_rate(user_client, rig):
    async with TestSessionLocal() as session:
        session.add(FxRate(quote="EUR", day=FROZEN_NOW.date() - timedelta(days=1), rate=Decimal("0.9")))
        await session.commit()
    created = await create(user_client, price="90", currency="EUR")
    await rig.start()
    rig.price("bitcoin", "99.9")  # 89.91 €
    assert await rig.flush() == (0, 0)
    rig.price("bitcoin", "100.1")  # 90.09 €
    assert await rig.flush() == (1, 0)
    assert (await stored(created["id"])).last_triggered_value == Decimal("90.09")
    [notification] = await notifications()
    assert notification.title == "Bitcoin above €90"
    assert notification.body.startswith("BTC is at €90.09")


async def test_a_repeating_alert_fires_again_only_after_the_price_moves_back_past_the_margin(user_client, rig):
    created = await create(user_client, price="100", repeat=True)
    await rig.start()
    rig.price("bitcoin", "99")
    rig.price("bitcoin", "100")
    assert await rig.flush() == (1, 0)
    for wobble in ["99.8", "100.2", "99.6", "100.1"]:  # on the line, less than 0.5 % back
        rig.price("bitcoin", wobble)
    assert await rig.flush() == (0, 0)
    rig.price("bitcoin", "99.5")  # 0.5 % below: armed again
    assert await rig.flush() == (0, 1)
    rig.price("bitcoin", "100")
    assert await rig.flush() == (1, 0)
    row = await stored(created["id"])
    assert (row.status, row.trigger_count, row.version) == ("ACTIVE", 2, 4)
    assert len(await notifications()) == 2


async def test_a_change_alert_fires_on_the_24h_move(user_client, rig):
    await create(user_client, kind="CHANGE_UP", percent=5)
    await create(user_client, kind="CHANGE_DOWN", percent=3)
    await rig.start()
    rig.price("bitcoin", "104", open_24h="100")
    assert await rig.flush() == (0, 0)
    rig.price("bitcoin", "105", open_24h="100")
    assert await rig.flush() == (1, 0)
    rig.price("ethereum", "100")
    titles = [n.title for n in await notifications()]
    assert titles == ["Bitcoin up 5% in 24 h"]


async def test_the_database_lets_a_version_fire_only_once(user_client, market):
    """Two leaders, a retry, a stale copy: the second firing of a version finds nothing."""
    created = await create(user_client)
    await fire_directly(created["id"])
    async with TestSessionLocal() as session:  # someone still holding version 1 tries again
        await session.execute(
            PriceAlert.__table__.update().where(PriceAlert.id == uuid.UUID(created["id"])).values(status="ACTIVE", armed=True)
        )
        await session.commit()
    from app.domain.alert_book import WatchedAlert

    stale = WatchedAlert(uuid.UUID(created["id"]), 1, uuid.uuid4(), "bitcoin", "PRICE_ABOVE", Decimal(105), "USD", False, "ACTIVE", True)
    request = FireRequest(stale, Decimal(106), uuid.uuid4(), "t", "b", {}, clock.utc_now())
    assert await fire(PlainConnection(), [request], clock.utc_now()) == {}
    assert len(await notifications()) == 1


async def test_the_running_leader_fires_within_a_moment_and_survives_a_graceful_stop(user_client, market, make_lock, redis):
    await create(user_client, price="101")
    lock = make_lock()
    await lock.acquire()
    ticks = [
        Tick("bitcoin", Decimal(100), FROZEN_NOW + timedelta(milliseconds=10), "coinbase"),
        Tick("bitcoin", Decimal(102), FROZEN_NOW + timedelta(milliseconds=20), "coinbase"),
    ]

    class Script:
        name = "script"

        async def ticks(self):
            for item in ticks:
                yield item
            await asyncio.Event().wait()

    watcher = AlertWatcher(lock, now=lambda: clock.utc_now(), sync_seconds=0.05)
    engine = MarketEngine(lock, redis, lambda c, s: Script(), 0.05, 0.1, 0.05, alerts=watcher, alert_interval_seconds=0.05)
    stop = asyncio.Event()
    running = asyncio.create_task(engine.run(stop))
    try:
        for _ in range(100):
            if len(await notifications()) == 1:
                break
            await asyncio.sleep(0.02)
        assert len(await notifications()) == 1
    finally:
        stop.set()
        await asyncio.wait_for(running, 5)
    async with TestSessionLocal() as session:
        assert await session.scalar(select(func.count()).select_from(Notification)) == 1


async def test_a_new_leader_starts_from_what_the_database_says(user_client, rig, make_lock, redis):
    first = await create(user_client, price="105")
    second = await create(user_client, kind="PRICE_BELOW", price="50", repeat=True)
    await fire_directly(first["id"])  # done before the takeover
    async with TestSessionLocal() as session:  # and the repeating one waits to re-arm
        row = await session.get(PriceAlert, uuid.UUID(second["id"]))
        row.armed = False
        row.version = 5
        await session.commit()
    await rig.start()
    assert rig.watcher.book.counts() == {"armed": 0, "waiting": 1, "pending": 0}
    rig.price("bitcoin", "102")
    rig.price("bitcoin", "105")
    # The one fired before the takeover stays fired; the waiting "below 50"
    # is armed again (the price is far above 50 × 1.005), from version 5.
    assert await rig.flush() == (0, 1)
    row = await stored(second["id"])
    assert (row.armed, row.version) == (True, 6)
    assert (await stored(first["id"])).status == "TRIGGERED"


async def test_settings_currency_is_read_only_for_price_alerts(user_client, market):
    async with TestSessionLocal() as session:
        assert await session.scalar(select(func.count()).select_from(UserSettings)) == 0
    change = await create(user_client, kind="CHANGE_UP")
    assert change["currency"] is None


async def test_the_full_load_reads_every_active_alert_once_across_pages(user_client, market):
    from app.ingester.alert_store import load_alert_pages

    made = set()
    for _ in range(5):
        made.add((await create(user_client))["id"])
    paused = await create(user_client)
    await user_client.patch(f"{API}/me/alerts/{paused['id']}", json={"status": "PAUSED"})
    pages = []
    async for page in load_alert_pages(PlainConnection(), page_size=2):
        pages.append(len(page))
        made -= {str(alert.id) for alert in page}
    assert pages == [2, 2, 1] and made == set()  # every ACTIVE one, once; not the paused one


async def test_the_database_guards_do_not_rely_on_the_version_alone(user_client, market):
    """
    Every write bumps the version, so the version check alone refuses stale
    firings. The status / armed conditions are the second guard: a writer
    that forgot the version still can't make a paused alert fire, or re-arm
    an alert that changed.
    """
    from app.domain.alert_book import WatchedAlert
    from app.ingester.alert_store import rearm

    paused = await create(user_client)
    waiting = await create(user_client, repeat=True)
    async with TestSessionLocal() as session:  # changed WITHOUT bumping the version
        await session.execute(PriceAlert.__table__.update().where(PriceAlert.id == uuid.UUID(paused["id"])).values(status="PAUSED"))
        await session.execute(PriceAlert.__table__.update().where(PriceAlert.id == uuid.UUID(waiting["id"])).values(armed=False, version=2))
        await session.commit()
    copy = WatchedAlert(uuid.UUID(paused["id"]), 1, uuid.uuid4(), "bitcoin", "PRICE_ABOVE", Decimal(105), "USD", False, "ACTIVE", True)
    request = FireRequest(copy, Decimal(106), uuid.uuid4(), "t", "b", {}, clock.utc_now())
    assert await fire(PlainConnection(), [request], clock.utc_now()) == {}
    stale = WatchedAlert(uuid.UUID(waiting["id"]), 1, uuid.uuid4(), "bitcoin", "PRICE_ABOVE", Decimal(105), "USD", True, "ACTIVE", False)
    assert await rearm(PlainConnection(), [stale], clock.utc_now()) == {}  # version 1 is gone
    current = WatchedAlert(uuid.UUID(waiting["id"]), 2, uuid.uuid4(), "bitcoin", "PRICE_ABOVE", Decimal(105), "USD", True, "ACTIVE", False)
    assert list((await rearm(PlainConnection(), [current], clock.utc_now())).values()) == [3]
    assert await notifications() == []
