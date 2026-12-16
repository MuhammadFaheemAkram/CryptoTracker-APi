"""
Devices and push tokens (Phase 7B, from RoamReady): the four rules in
app/models/device.py, and how login / logout keep them.
"""

import uuid
from datetime import timedelta

from sqlalchemy import select, update

from app.core import clock
from app.models import Device
from app.services.device_service import remove_stale_devices
from tests.conftest import API, bearer, create_user, login, make_client
from tests.test_contract import check_against_fixture

PHONE = "00000000-0000-4000-b000-000000000001"
TABLET = "00000000-0000-4000-b000-000000000002"
TOKEN_A = "fcm-token-aaaaaaaaaaaaaaaaaaaaaaaa:APA91b"
TOKEN_B = "fcm-token-bbbbbbbbbbbbbbbbbbbbbbbb:APA91b"


def device_body(token: str | None = TOKEN_A, platform: str = "ANDROID") -> dict:
    return {
        "platform": platform,
        "pushToken": token,
        "appVersion": "1.0.0 (1)",
        "osVersion": "Android 16",
        "locale": "en-PK",
        "timeZone": "Asia/Karachi",
    }


async def all_devices(db) -> list[Device]:
    db.expire_all()
    return list(await db.scalars(select(Device).order_by(Device.created_at)))


async def logged_in_as(client, email: str, installation_id: str | None):
    await create_user(email)
    tokens = await login(client, email, installation_id=installation_id)
    return tokens, make_client(bearer(tokens))


async def test_register_device_is_idempotent(client, db):
    _, sara = await logged_in_as(client, "sara@example.com", PHONE)
    async with sara:
        first = await sara.put(f"{API}/me/devices/{PHONE}", json=device_body())
        second = await sara.put(f"{API}/me/devices/{PHONE}", json=device_body())
        listed = await sara.get(f"{API}/me/devices")

    assert first.status_code == 200, first.text
    body = second.json()
    assert (body["installationId"], body["platform"], body["hasPushToken"]) == (PHONE, "ANDROID", True)
    assert "pushToken" not in body  # never echoed back
    assert body["lastSeenAt"].endswith("Z")
    assert len(listed.json()) == 1
    assert len(await all_devices(db)) == 1


async def test_a_person_can_have_many_devices(client):
    _, sara = await logged_in_as(client, "sara@example.com", PHONE)
    async with sara:
        await sara.put(f"{API}/me/devices/{PHONE}", json=device_body(TOKEN_A))
        await sara.put(f"{API}/me/devices/{TABLET}", json=device_body(TOKEN_B, platform="IOS"))
        listed = (await sara.get(f"{API}/me/devices")).json()
    assert {device["platform"] for device in listed} == {"ANDROID", "IOS"}


async def test_a_new_token_updates_the_same_row(client, db):
    _, sara = await logged_in_as(client, "sara@example.com", PHONE)
    async with sara:
        await sara.put(f"{API}/me/devices/{PHONE}", json=device_body(TOKEN_A))
        await sara.put(f"{API}/me/devices/{PHONE}", json=device_body(TOKEN_B))
    devices = await all_devices(db)
    assert [device.push_token for device in devices] == [TOKEN_B]


async def test_a_push_token_moves_to_the_new_installation(client, db):
    """Rule 3: one token, one installation (an app restored from a backup)."""
    _, sara = await logged_in_as(client, "sara@example.com", PHONE)
    async with sara:
        await sara.put(f"{API}/me/devices/{PHONE}", json=device_body(TOKEN_A))
        moved = await sara.put(f"{API}/me/devices/{TABLET}", json=device_body(TOKEN_A))
    assert moved.status_code == 200
    by_installation = {str(device.installation_id): device.push_token for device in await all_devices(db)}
    assert by_installation == {PHONE: None, TABLET: TOKEN_A}


async def test_the_push_token_can_be_cleared(client):
    """Notifications turned off in the OS: the app sends pushToken = null."""
    _, sara = await logged_in_as(client, "sara@example.com", PHONE)
    async with sara:
        await sara.put(f"{API}/me/devices/{PHONE}", json=device_body(TOKEN_A))
        cleared = await sara.put(f"{API}/me/devices/{PHONE}", json=device_body(None))
    assert cleared.json()["hasPushToken"] is False


async def test_logout_removes_the_device(client, db):
    """Rule 4: after logout, no more alerts to that phone."""
    tokens, sara = await logged_in_as(client, "sara@example.com", PHONE)
    async with sara:
        await sara.put(f"{API}/me/devices/{PHONE}", json=device_body())
    assert len(await all_devices(db)) == 1
    await client.post(f"{API}/auth/logout", json={"refresh_token": tokens["refresh_token"]})
    assert await all_devices(db) == []


async def test_logout_on_the_phone_keeps_the_tablet(client, db):
    await create_user("sara@example.com")
    phone_tokens = await login(client, "sara@example.com", installation_id=PHONE)
    tablet_tokens = await login(client, "sara@example.com", installation_id=TABLET)
    async with make_client(bearer(phone_tokens)) as phone:
        await phone.put(f"{API}/me/devices/{PHONE}", json=device_body(TOKEN_A))
    async with make_client(bearer(tablet_tokens)) as tablet:
        await tablet.put(f"{API}/me/devices/{TABLET}", json=device_body(TOKEN_B, platform="IOS"))

    await client.post(f"{API}/auth/logout", json={"refresh_token": phone_tokens["refresh_token"]})

    assert [str(device.installation_id) for device in await all_devices(db)] == [TABLET]
    still_works = await client.post(f"{API}/auth/refresh", json={"refresh_token": tablet_tokens["refresh_token"]})
    assert still_works.status_code == 200


async def test_another_person_logging_in_on_the_same_phone_takes_it_over(client, db):
    """
    Rule 2 at login: Sara's session on the phone ends and her device row
    (with its push token) is deleted, so Omar never sees her price alerts.
    """
    sara_tokens, sara = await logged_in_as(client, "sara@example.com", PHONE)
    async with sara:
        await sara.put(f"{API}/me/devices/{PHONE}", json=device_body(TOKEN_A))

    _, omar = await logged_in_as(client, "omar@example.com", PHONE)
    assert await all_devices(db) == []  # Sara's row is gone at Omar's login
    sara_refresh = await client.post(f"{API}/auth/refresh", json={"refresh_token": sara_tokens["refresh_token"]})
    assert sara_refresh.status_code == 401  # her session on that phone ended

    async with omar:
        omar_id = (await omar.get(f"{API}/me")).json()["id"]
        await omar.put(f"{API}/me/devices/{PHONE}", json=device_body(TOKEN_A))
    devices = await all_devices(db)
    assert [(str(device.user_id), device.push_token) for device in devices] == [(omar_id, TOKEN_A)]


async def test_logging_in_again_on_my_own_phone_keeps_my_device_but_one_session(client, db):
    await create_user("sara@example.com")
    first = await login(client, "sara@example.com", installation_id=PHONE)
    async with make_client(bearer(first)) as sara:
        await sara.put(f"{API}/me/devices/{PHONE}", json=device_body())

    second = await login(client, "sara@example.com", installation_id=PHONE)
    assert len(await all_devices(db)) == 1  # the same person: the row stays
    old_session = await client.post(f"{API}/auth/refresh", json={"refresh_token": first["refresh_token"]})
    assert old_session.status_code == 401  # but only ONE session per installation
    new_session = await client.post(f"{API}/auth/refresh", json={"refresh_token": second["refresh_token"]})
    assert new_session.status_code == 200


async def test_a_refreshed_session_still_knows_its_installation(client, db):
    """So a logout after a refresh still removes the device."""
    tokens, sara = await logged_in_as(client, "sara@example.com", PHONE)
    async with sara:
        await sara.put(f"{API}/me/devices/{PHONE}", json=device_body())
    refreshed = (await client.post(f"{API}/auth/refresh", json={"refresh_token": tokens["refresh_token"]})).json()
    await client.post(f"{API}/auth/logout", json={"refresh_token": refreshed["refresh_token"]})
    assert await all_devices(db) == []


async def test_deleting_a_device_only_touches_my_own(client, db):
    _, sara = await logged_in_as(client, "sara@example.com", PHONE)
    async with sara:
        await sara.put(f"{API}/me/devices/{PHONE}", json=device_body())
    _, omar = await logged_in_as(client, "omar@example.com", TABLET)
    async with omar:
        assert (await omar.get(f"{API}/me/devices")).json() == []  # Sara's phone isn't in his list
        attempt = await omar.delete(f"{API}/me/devices/{PHONE}")
    assert attempt.status_code == 204  # no hint either way
    assert len(await all_devices(db)) == 1  # Sara's phone is untouched

    async with make_client(sara.headers) as sara_again:
        mine = await sara_again.delete(f"{API}/me/devices/{PHONE}")
    assert mine.status_code == 204
    assert await all_devices(db) == []


async def test_device_validation(client):
    _, sara = await logged_in_as(client, "sara@example.com", PHONE)
    async with sara:
        bad_platform = await sara.put(f"{API}/me/devices/{PHONE}", json=device_body() | {"platform": "WINDOWS"})
        bad_zone = await sara.put(f"{API}/me/devices/{PHONE}", json=device_body() | {"timeZone": "Mars/Base"})
        bad_token = await sara.put(f"{API}/me/devices/{PHONE}", json=device_body("short"))
        bad_locale = await sara.put(f"{API}/me/devices/{PHONE}", json=device_body() | {"locale": "en-US-u-rg-pkzzzz!"})
        extra = await sara.put(f"{API}/me/devices/{PHONE}", json=device_body() | {"pushEnabled": True})
        bad_id = await sara.put(f"{API}/me/devices/not-a-uuid", json=device_body())
        anonymous = await make_client().put(f"{API}/me/devices/{PHONE}", json=device_body())
    for response in (bad_platform, bad_zone, bad_token, bad_locale, extra, bad_id):
        assert response.status_code == 422, response.text
    assert anonymous.status_code == 401


async def test_login_refuses_a_malformed_installation_id(client):
    await create_user("sara@example.com")
    response = await client.post(
        f"{API}/auth/login",
        data={"username": "sara@example.com", "password": "a-long-test-password"},
        headers={"X-Installation-ID": "my-phone"},
    )
    assert response.status_code == 422


async def test_installations_not_seen_for_sixty_days_are_removed(client, db):
    """The worker's daily clean-up: the old phone in a drawer stops getting alerts."""
    _, sara = await logged_in_as(client, "sara@example.com", PHONE)
    async with sara:
        await sara.put(f"{API}/me/devices/{PHONE}", json=device_body(TOKEN_A))
        await sara.put(f"{API}/me/devices/{TABLET}", json=device_body(TOKEN_B))
    now = clock.utc_now()
    await db.execute(update(Device).where(Device.installation_id == uuid.UUID(TABLET)).values(last_seen_at=now - timedelta(days=61)))
    await db.execute(update(Device).where(Device.installation_id == uuid.UUID(PHONE)).values(last_seen_at=now - timedelta(days=59)))
    await db.commit()
    assert await remove_stale_devices(db, now, 60) == 1
    await db.commit()
    assert [str(device.installation_id) for device in await all_devices(db)] == [PHONE]


async def test_the_device_contract(client):
    _, sara = await logged_in_as(client, "sara@example.com", PHONE)
    async with sara:
        await sara.put(f"{API}/me/devices/{PHONE}", json=device_body())
        listed = (await sara.get(f"{API}/me/devices")).json()
    check_against_fixture("me_devices_v1.json", listed)
