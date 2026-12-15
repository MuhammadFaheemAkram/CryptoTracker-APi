"""
Phase 6A, settings (app/services/settings_service.py): defaults without a
row, partial updates that don't overwrite each other, validation, privacy.
"""

import asyncio

import pytest
from sqlalchemy import func, select

from app.models import UserSettings
from tests.conftest import API, TestSessionLocal, bearer, create_user, login, make_client

SETTINGS = f"{API}/me/settings"


async def settings_rows() -> int:
    async with TestSessionLocal() as session:
        return await session.scalar(select(func.count()).select_from(UserSettings))


async def test_the_defaults_need_no_row(user_client):
    response = await user_client.get(SETTINGS)
    assert response.status_code == 200
    assert response.json() == {"currency": "USD", "appearance": "SYSTEM", "updatedAt": None}
    assert response.headers["cache-control"] == "private, no-store"
    assert await settings_rows() == 0  # a GET writes nothing


async def test_a_change_keeps_the_other_field(user_client, frozen_clock):
    response = await user_client.patch(SETTINGS, json={"currency": "EUR"})
    assert response.status_code == 200
    assert response.json() == {"currency": "EUR", "appearance": "SYSTEM", "updatedAt": "2026-12-13T12:00:30.000Z"}
    frozen_clock.set("2026-12-13T12:05:00+00:00")
    response = await user_client.patch(SETTINGS, json={"appearance": "DARK"})
    assert response.json() == {"currency": "EUR", "appearance": "DARK", "updatedAt": "2026-12-13T12:05:00.000Z"}
    assert (await user_client.get(SETTINGS)).json()["currency"] == "EUR"
    assert await settings_rows() == 1


async def test_two_phones_changing_different_fields_at_once_both_win(user_client, client):
    async with make_client(bearer(await login(client, "sara@example.com"))) as tablet:
        await asyncio.gather(
            user_client.patch(SETTINGS, json={"currency": "JPY"}),
            tablet.patch(SETTINGS, json={"appearance": "LIGHT"}),
        )
    body = (await user_client.get(SETTINGS)).json()
    assert (body["currency"], body["appearance"]) == ("JPY", "LIGHT")


async def test_an_empty_patch_changes_nothing(user_client):
    response = await user_client.patch(SETTINGS, json={})
    assert response.status_code == 200 and response.json()["updatedAt"] is None
    assert await settings_rows() == 0


@pytest.mark.parametrize("body", [
    {"currency": "PKR"},
    {"currency": "eur"},
    {"currency": None},
    {"appearance": "BLUE"},
    {"tickInterval": 1000},  # a device setting, not an account one
])
async def test_invalid_settings(user_client, body):
    response = await user_client.patch(SETTINGS, json=body)
    assert response.status_code == 422, body


async def test_settings_are_per_person_and_private(user_client, client):
    await user_client.patch(SETTINGS, json={"currency": "GBP"})
    await create_user("omar@example.com", name="Omar")
    async with make_client(bearer(await login(client, "omar@example.com"))) as omar:
        assert (await omar.get(SETTINGS)).json()["currency"] == "USD"
    assert (await client.get(SETTINGS)).status_code == 401
