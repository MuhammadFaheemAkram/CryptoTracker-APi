"""
Alerts on the stream (Phase 7B): `auth` signs a connection in, and the
ingester's announcements reach exactly that person's signed-in phones, at
once. A real uvicorn and real WebSocket clients (tests/test_stream_live.py's
harness), the real announcer publishing on the test Redis.
"""

import asyncio
import uuid
from datetime import timedelta

import pytest
from sqlalchemy import update

from app.core.database import get_session_factory
from app.core.security import create_access_token
from app.ingester.announcer import AlertAnnouncer, FiredNotification, notification_json
from app.main import app
from app.models import User
from app.stream.hub import Listener, QuoteHub
from tests.conftest import FROZEN_NOW, TestSessionLocal, create_user
from tests.test_contract import check_against_fixture
from tests.test_stream_live import COINS, Phone, Publisher, StreamServer, quote

NOTIFICATION_ID = uuid.UUID("00000000-0000-4000-c000-000000000001")
ALERT_ID = uuid.UUID("00000000-0000-4000-a000-000000000001")


@pytest.fixture
async def server(redis):
    """The real app on uvicorn, with a market in Redis (as tests/test_stream_live.py does)."""
    publisher = Publisher(redis)
    await publisher.batch(*[quote(coin_id, "100") for coin_id in COINS])
    server = StreamServer()
    await server.start()
    yield server
    await server.stop()


@pytest.fixture(autouse=True)
def stream_uses_the_test_database():
    app.dependency_overrides[get_session_factory] = lambda: TestSessionLocal
    yield
    app.dependency_overrides.pop(get_session_factory, None)


def fired(user_id: uuid.UUID, notification_id: uuid.UUID = NOTIFICATION_ID) -> FiredNotification:
    return FiredNotification(
        id=notification_id, user_id=user_id, alert_id=ALERT_ID, coin_id="bitcoin",
        title="Bitcoin above €65,000", body="BTC is at €65,120.40 (+3.12% in 24 h).",
        data={"alertId": str(ALERT_ID), "alertKind": "PRICE_ABOVE", "coinId": "bitcoin", "currency": "EUR",
              "target": "65000", "targetPct": None, "value": "65120.4", "change24hPct": 3.12, "priceUsd": "69890.12"},
        quoted_at=FROZEN_NOW, created_at=FROZEN_NOW + timedelta(milliseconds=180),
    )


async def signed_in(server, user: User, expires_in: timedelta | None = None) -> tuple[Phone, dict]:
    phone = await Phone.connect(server)
    await phone.expect("hello")
    await phone.send(type="auth", token=create_access_token(user.id, expires_in))
    return phone, await phone.expect("authed")


async def nothing_arrives(phone: Phone, seconds: float = 0.4) -> None:
    """No message but heartbeats for a while."""
    try:
        async with asyncio.timeout(seconds):
            while True:
                message = await phone.recv(seconds)
                assert message["type"] == "heartbeat", message
    except TimeoutError:
        pass


async def test_a_signed_in_phone_gets_its_alerts_and_nobody_elses(server, redis):
    sara = await create_user("sara@example.com")
    omar = await create_user("omar@example.com")
    sara_phone, authed = await signed_in(server, sara)
    sara_tablet, _ = await signed_in(server, sara)
    omar_phone, _ = await signed_in(server, omar)
    anonymous = await Phone.connect(server)
    await anonymous.expect("hello")
    assert authed["userId"] == str(sara.id) and authed["expiresAt"].endswith("Z")

    await AlertAnnouncer(redis, None).announce([fired(sara.id)])

    for phone in (sara_phone, sara_tablet):
        message = await phone.expect("alert")
        assert message["notification"] == notification_json(fired(sara.id))  # GET /me/notifications' shape
    await nothing_arrives(omar_phone)
    await nothing_arrives(anonymous)
    for phone in (sara_phone, sara_tablet, omar_phone, anonymous):
        await phone.close()


async def test_alerts_are_never_conflated_and_come_in_order(server, redis):
    """Unlike prices, every alert counts: three in a row are three messages."""
    sara = await create_user("sara@example.com")
    phone, _ = await signed_in(server, sara)
    announcer = AlertAnnouncer(redis, None)
    ids = [uuid.uuid4() for _ in range(3)]
    await announcer.announce([fired(sara.id, ids[0]), fired(sara.id, ids[1])])
    await announcer.announce([fired(sara.id, ids[2])])
    received = []
    for _ in ids:
        received.append((await phone.expect("alert"))["notification"]["id"])
    assert received == [str(one) for one in ids]
    await phone.close()


async def test_a_bad_token_is_an_error_and_the_market_keeps_flowing(server, redis):
    sara = await create_user("sara@example.com")
    phone = await Phone.connect(server)
    await phone.expect("hello")
    await phone.send(type="auth", token="not.a.token")
    error = await phone.expect("error")
    assert error["code"] == "invalid_token"
    await phone.send(type="ping", id="still-here")
    assert (await phone.expect("pong"))["id"] == "still-here"  # the connection stays
    await AlertAnnouncer(redis, None).announce([fired(sara.id)])
    await nothing_arrives(phone)
    await phone.close()


async def test_a_disabled_account_cannot_sign_in(server):
    sara = await create_user("sara@example.com")
    async with TestSessionLocal() as session:
        await session.execute(update(User).where(User.id == sara.id).values(disabled_at=FROZEN_NOW))
        await session.commit()
    phone = await Phone.connect(server)
    await phone.expect("hello")
    await phone.send(type="auth", token=create_access_token(sara.id))
    assert (await phone.expect("error"))["code"] == "invalid_token"
    await phone.close()


async def test_auth_with_null_signs_this_connection_out(server, redis):
    """The app logged out: its open socket must stop receiving the person's alerts."""
    sara = await create_user("sara@example.com")
    phone, _ = await signed_in(server, sara)
    await phone.send(type="auth", token=None)
    assert await phone.expect("authed") == {"type": "authed", "userId": None, "expiresAt": None}
    await AlertAnnouncer(redis, None).announce([fired(sara.id)])
    await nothing_arrives(phone)
    await phone.close()


async def test_signing_in_as_someone_else_moves_the_connection(server, redis):
    sara = await create_user("sara@example.com")
    omar = await create_user("omar@example.com")
    phone, _ = await signed_in(server, sara)
    await phone.send(type="auth", token=create_access_token(omar.id))
    assert (await phone.expect("authed"))["userId"] == str(omar.id)
    await AlertAnnouncer(redis, None).announce([fired(sara.id)])
    await nothing_arrives(phone)
    await AlertAnnouncer(redis, None).announce([fired(omar.id)])
    assert (await phone.expect("alert"))["notification"]["id"] == str(NOTIFICATION_ID)
    await phone.close()


async def test_the_connection_signs_out_when_its_token_expires(server, redis):
    """A stolen token can't keep a socket listening to someone's alerts for ever."""
    sara = await create_user("sara@example.com")
    phone, _ = await signed_in(server, sara, expires_in=timedelta(seconds=1))
    assert await phone.expect("auth_expired", timeout=3) == {"type": "auth_expired"}
    await AlertAnnouncer(redis, None).announce([fired(sara.id)])
    await nothing_arrives(phone)
    # A fresh token signs it in again.
    await phone.send(type="auth", token=create_access_token(sara.id))
    await phone.expect("authed")
    await AlertAnnouncer(redis, None).announce([fired(sara.id)])
    await phone.expect("alert")
    await phone.close()


async def test_the_authed_and_alert_messages_are_exactly_their_v1_fixtures(server, redis):
    sara = await create_user("sara@example.com")
    phone, authed = await signed_in(server, sara)
    check_against_fixture("stream_authed_v1.json", {**authed, "userId": "00000000-0000-4000-8000-000000000001", "expiresAt": "2026-12-13T13:00:30.000Z"})
    await AlertAnnouncer(redis, None).announce([fired(sara.id)])
    check_against_fixture("stream_alert_v1.json", await phone.expect("alert"))
    await phone.close()


# ------------------------------------------------------------------ the hub, without sockets


def test_the_hub_forgets_a_phone_that_leaves_and_ignores_malformed_announcements():
    hub = QuoteHub()
    phone = Listener("1.2.3.4")
    hub.add(phone)
    user_id = uuid.uuid4()
    hub.sign_in(phone, user_id, deadline=10**9)
    assert hub.signed_in(user_id) == 1
    assert hub.handle_alerts({"notifications": "nope"}) == 0
    assert hub.handle_alerts({"notifications": [{"userId": "not-a-uuid", "notification": {}}, 7]}) == 0
    assert hub.handle_alerts({"notifications": [{"userId": str(user_id), "notification": {"id": "n1"}}]}) == 1
    assert phone.outbox[-1] == '{"type":"alert","notification":{"id":"n1"}}'
    hub.remove(phone)
    assert hub.signed_in(user_id) == 0
    assert hub.handle_alerts({"notifications": [{"userId": str(user_id), "notification": {"id": "n2"}}]}) == 0
