"""
Sign-up, login, refresh and logout (from FlagKit, which took them from
RoamReady, DevJourney and ConnectHub), plus the sign-up race on one email.
"""

import asyncio

from sqlalchemy import func, select

from app.models import RefreshToken, User
from tests.conftest import API, TEST_PASSWORD, bearer, create_user, login, make_client, warm_up_pool


async def register(client, name="Maya Chen", email="maya@example.com", password=TEST_PASSWORD):
    return await client.post(f"{API}/auth/register", json={"name": name, "email": email, "password": password})


# ------------------------------------------------------------------ register


async def test_register_creates_an_account(client):
    response = await register(client)
    assert response.status_code == 201, response.text
    body = response.json()
    assert body["name"] == "Maya Chen"
    assert body["email"] == "maya@example.com"
    assert "hashedPassword" not in body
    # ISO-8601 in UTC with a Z (the phone converts it to its own zone).
    assert body["createdAt"].endswith("Z")
    assert "role" not in body


async def test_register_normalizes_email_and_rejects_duplicates(client):
    first = await register(client, email="  Maya@Example.COM ")
    assert first.status_code == 201
    assert first.json()["email"] == "maya@example.com"

    again = await register(client, name="Another Maya", email="maya@example.com")
    assert again.status_code == 409
    assert again.json()["code"] == "EMAIL_TAKEN"


async def test_two_sign_ups_with_one_email_at_once(client, db):
    """Both pass the "is it free?" check; the UNIQUE index lets one in, the other gets EMAIL_TAKEN (not a 500)."""
    await warm_up_pool(4)
    results = await asyncio.gather(register(client, name="First"), register(client, name="Second"))
    codes = sorted([results[0].status_code, results[1].status_code])
    assert codes == [201, 409]
    for result in results:
        if result.status_code == 409:
            assert result.json()["code"] == "EMAIL_TAKEN"
    assert await db.scalar(select(func.count()).select_from(User)) == 1


async def test_register_validates_fields(client):
    response = await client.post(f"{API}/auth/register", json={"name": "M", "email": "not-an-email", "password": "short"})
    assert response.status_code == 422
    fields = set()
    for error in response.json()["errors"]:
        fields.add(error["field"])
    assert fields == {"name", "email", "password"}
    # The password the client sent is never echoed back in the error.
    assert "short" not in response.text


async def test_register_rejects_unknown_fields(client):
    response = await client.post(
        f"{API}/auth/register",
        json={"name": "Maya", "email": "maya@example.com", "password": TEST_PASSWORD, "isAdmin": True},
    )
    assert response.status_code == 422


async def test_register_is_rate_limited_per_ip(client):
    for number in range(10):
        response = await register(client, email=f"user{number}@example.com")
        assert response.status_code == 201
    response = await register(client, email="user10@example.com")
    assert response.status_code == 429
    assert response.json()["code"] == "RATE_LIMITED"
    assert int(response.headers["Retry-After"]) >= 1


# --------------------------------------------------------------------- login


async def test_login_and_me(client):
    await create_user("sara@example.com", name="Sara Ahmed")
    tokens = await login(client, "sara@example.com")
    assert tokens["token_type"] == "bearer"

    async with make_client(bearer(tokens)) as logged_in:
        me = await logged_in.get(f"{API}/me")
    assert me.status_code == 200
    assert me.json()["email"] == "sara@example.com"
    assert me.json()["name"] == "Sara Ahmed"


async def test_login_errors_do_not_reveal_which_part_was_wrong(client):
    await create_user("sara@example.com")
    wrong_password = await client.post(f"{API}/auth/login", data={"username": "sara@example.com", "password": "nope-nope-nope"})
    unknown_email = await client.post(f"{API}/auth/login", data={"username": "who@example.com", "password": TEST_PASSWORD})
    assert wrong_password.status_code == 401
    assert unknown_email.status_code == 401
    assert wrong_password.json()["detail"] == unknown_email.json()["detail"]


async def test_wrong_passwords_are_counted(client):
    """The rate-limit count is committed BEFORE the check, so failures can't roll it back."""
    await create_user("sara@example.com")
    for _ in range(5):
        response = await client.post(f"{API}/auth/login", data={"username": "sara@example.com", "password": "wrong-password"})
        assert response.status_code == 401
    blocked = await client.post(f"{API}/auth/login", data={"username": "sara@example.com", "password": TEST_PASSWORD})
    assert blocked.status_code == 429


async def test_requests_without_or_with_a_bad_token(client):
    assert (await client.get(f"{API}/me")).status_code == 401
    response = await client.get(f"{API}/me", headers={"Authorization": "Bearer not-a-jwt"})
    assert response.status_code == 401
    assert response.json()["code"] == "UNAUTHORIZED"


async def test_disabled_account_gets_403(client, db, frozen_clock):
    user = await create_user("sara@example.com")
    tokens = await login(client, "sara@example.com")
    row = await db.get(User, user.id)
    row.disabled_at = frozen_clock.now()
    await db.commit()
    async with make_client(bearer(tokens)) as logged_in:
        assert (await logged_in.get(f"{API}/me")).status_code == 403
    refreshed = await client.post(f"{API}/auth/refresh", json={"refresh_token": tokens["refresh_token"]})
    assert refreshed.status_code == 403
    again = await client.post(f"{API}/auth/login", data={"username": "sara@example.com", "password": TEST_PASSWORD})
    assert again.status_code == 403


# -------------------------------------------------------------- refresh/logout


async def test_refresh_rotates_and_detects_reuse(client):
    await create_user("sara@example.com")
    first = await login(client, "sara@example.com")

    second = await client.post(f"{API}/auth/refresh", json={"refresh_token": first["refresh_token"]})
    assert second.status_code == 200
    second = second.json()
    assert second["refresh_token"] != first["refresh_token"]

    # The old token again = a replay: refused, and the whole family dies...
    replay = await client.post(f"{API}/auth/refresh", json={"refresh_token": first["refresh_token"]})
    assert replay.status_code == 401
    # ...including the newest token.
    newest = await client.post(f"{API}/auth/refresh", json={"refresh_token": second["refresh_token"]})
    assert newest.status_code == 401


async def test_two_refreshes_at_once_only_one_wins(client):
    """FOR UPDATE on the token row: the second waits, then sees it used (a reuse)."""
    await create_user("sara@example.com")
    tokens = await login(client, "sara@example.com")
    body = {"refresh_token": tokens["refresh_token"]}
    results = await asyncio.gather(
        client.post(f"{API}/auth/refresh", json=body),
        client.post(f"{API}/auth/refresh", json=body),
    )
    codes = sorted([results[0].status_code, results[1].status_code])
    assert codes == [200, 401]


async def test_logout_revokes_the_session(client, db):
    await create_user("sara@example.com")
    tokens = await login(client, "sara@example.com")
    response = await client.post(f"{API}/auth/logout", json={"refresh_token": tokens["refresh_token"]})
    assert response.status_code == 204
    refused = await client.post(f"{API}/auth/refresh", json={"refresh_token": tokens["refresh_token"]})
    assert refused.status_code == 401
    active = await db.scalar(select(func.count()).select_from(RefreshToken).where(RefreshToken.revoked_at.is_(None)))
    assert active == 0


async def test_logout_with_an_unknown_token_is_still_204(client):
    response = await client.post(f"{API}/auth/logout", json={"refresh_token": "never-issued"})
    assert response.status_code == 204
