"""
Phase 8B: what fuzzing found (scripts/fuzz_api.py with Schemathesis, and
reading the code it pointed at), each one fixed and now a test, so it can't
come back. docs/PHASE_8B_SUMMARY.md has the table.

The common cause: Pydantic's lax mode converts generously (a NUMBER becomes
a moment, 1 becomes true). A phone that sends those has a bug; it must get a
422 that says so, not a wrong value stored for ever.
"""

import uuid

import pytest

from tests.conftest import API

WATCHLIST = f"{API}/me/watchlist"
PORTFOLIO = f"{API}/me/portfolio"


def a_purchase(**changes) -> dict:
    body = {"id": str(uuid.uuid4()), "coinId": "bitcoin", "type": "BUY", "amount": "0.5", "price": "40000",
            "currency": "USD", "executedAt": "2026-12-01T10:00:00Z"}
    body.update(changes)
    return body


# ------------------------------------------------------------------ instants are text with a zone, never numbers


@pytest.mark.parametrize("added_at", [0, 1765000000, 1765000000.5, "1765000000"])
async def test_the_watchlist_import_refuses_a_number_as_a_moment(user_client, market, added_at):
    """{"addedAt": 0} was saved as "starred on 1 January 1970" (200)."""
    response = await user_client.post(f"{WATCHLIST}/import", json={"items": [{"coinId": "bitcoin", "addedAt": added_at}]})
    assert response.status_code == 422
    assert "ISO-8601" in response.text
    assert (await user_client.get(WATCHLIST)).json()["items"] == []  # nothing was starred


async def test_the_watchlist_import_refuses_a_moment_without_a_zone(user_client, market):
    """
    Found by reading the code the fuzzer pointed at, not by Schemathesis (its
    date-time strings always carry a zone): a naive time reached
    `added_at > now`, and comparing naive with aware raises TypeError: a 500.
    """
    response = await user_client.post(
        f"{WATCHLIST}/import", json={"items": [{"coinId": "bitcoin", "addedAt": "2026-12-01T10:00:00"}]}
    )
    assert response.status_code == 422
    ok = await user_client.post(
        f"{WATCHLIST}/import", json={"items": [{"coinId": "bitcoin", "addedAt": "2026-12-01T10:00:00+05:00"}]}
    )
    assert ok.status_code == 200
    assert ok.json()["items"] == [{"coinId": "bitcoin", "addedAt": "2026-12-01T05:00:00.000Z"}]


@pytest.mark.parametrize("added_at", [0, 1765000000, "2026-12-01T10:00:00", "yesterday"])
async def test_the_holdings_import_refuses_anything_but_a_moment_with_a_zone(user_client, market, added_at):
    item = {"id": str(uuid.uuid4()), "coinId": "bitcoin", "amount": "1", "buyPrice": "40000", "addedAt": added_at}
    response = await user_client.post(f"{PORTFOLIO}/import", json={"items": [item]})
    assert response.status_code == 422
    assert (await user_client.get(f"{PORTFOLIO}/transactions")).json()["items"] == []


@pytest.mark.parametrize("executed_at", [1765000000, "1765000000"])
async def test_a_transaction_refuses_a_number_as_its_time(user_client, market, executed_at):
    """1765000000 is a real moment in December 2025: lax Pydantic would have recorded the purchase then."""
    response = await user_client.post(f"{PORTFOLIO}/transactions", json=a_purchase(executedAt=executed_at))
    assert response.status_code == 422
    assert "ISO-8601" in response.text


async def test_an_edit_refuses_a_number_as_its_time(user_client, market):
    created = (await user_client.post(f"{PORTFOLIO}/transactions", json=a_purchase())).json()
    response = await user_client.patch(f"{PORTFOLIO}/transactions/{created['id']}", json={"executedAt": 1765000000})
    assert response.status_code == 422


# ------------------------------------------------------------------ a day is YYYY-MM-DD


@pytest.mark.parametrize("value", ["0", "20261201", "1765000000", "2026-12-1", "Dec 1 2026"])
async def test_the_rates_refuse_a_day_that_isnt_yyyy_mm_dd(client, value):
    """?date=0 answered 200: the rates of 1 January 1970 (none), marked stale."""
    response = await client.get(f"{API}/fx", params={"date": value})
    assert response.status_code == 422
    assert (await client.get(f"{API}/fx", params={"date": "2026-12-01"})).status_code == 200


# ------------------------------------------------------------------ true / false only


@pytest.mark.parametrize("value", [1, 0, "true", "yes"])
async def test_repeat_is_true_or_false_only(user_client, market, value):
    """{"repeat": 1} made a repeating alert: the phone sent a number where it means a switch."""
    body = {"id": str(uuid.uuid4()), "coinId": "bitcoin", "kind": "PRICE_ABOVE", "price": "100000", "currency": "USD",
            "repeat": value}
    assert (await user_client.post(f"{API}/me/alerts", json=body)).status_code == 422

    created = (await user_client.post(f"{API}/me/alerts", json={**body, "repeat": False})).json()
    response = await user_client.patch(f"{API}/me/alerts/{created['id']}", json={"repeat": value})
    assert response.status_code == 422


# ------------------------------------------------------------------ numbers too big to round


@pytest.mark.parametrize("percent", [5.072832770420691e27, 1e300, 1000.01, 0.001, 0])
async def test_an_enormous_percent_is_a_422_not_a_crash(user_client, market, percent):
    """{"percent": 5.07e+27} was a 500: rounding it to 2 decimals overflowed Decimal's 28 digits."""
    body = {"id": str(uuid.uuid4()), "coinId": "bitcoin", "kind": "CHANGE_UP", "percent": percent}
    response = await user_client.post(f"{API}/me/alerts", json=body)
    assert response.status_code == 422

    created = (await user_client.post(f"{API}/me/alerts", json={**body, "percent": 5})).json()
    response = await user_client.patch(f"{API}/me/alerts/{created['id']}", json={"percent": percent})
    assert response.status_code == 422
    assert (await user_client.patch(f"{API}/me/alerts/{created['id']}", json={"percent": 1000})).status_code == 200


async def test_the_schema_shows_the_percent_bounds():
    from app.main import app

    schema = app.openapi()["components"]["schemas"]["AlertCreate"]["properties"]["percent"]
    [number] = [option for option in schema["anyOf"] if option.get("type") == "number"]
    assert (number["minimum"], number["maximum"]) == (0.01, 1000)
