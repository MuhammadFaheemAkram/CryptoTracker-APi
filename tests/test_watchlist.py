"""
Phase 6A, the watchlist (app/services/watchlist_service.py): idempotent
star / unstar, the user's order and moves, the import at first sign-in,
the limit, privacy, and two phones writing at the same instant.
"""

import asyncio

import pytest
from sqlalchemy import select

from app.core.config import settings
from app.domain.fractional_index import REBALANCE_LENGTH
from app.models import User, WatchlistItem
from tests.conftest import API, TestSessionLocal, bearer, create_user, login, make_client

WATCHLIST = f"{API}/me/watchlist"


def coin_ids(body: dict) -> list[str]:
    result = []
    for item in body["items"]:
        result.append(item["coinId"])
    return result


async def star_all(client, *coins: str) -> dict:
    body = None
    for coin in coins:
        response = await client.put(f"{WATCHLIST}/{coin}")
        assert response.status_code in (200, 201), response.text
        body = response.json()
    return body


async def stored_positions() -> dict[str, str]:
    async with TestSessionLocal() as session:
        rows = await session.execute(select(WatchlistItem.coin_id, WatchlistItem.position))
        result = {}
        for coin_id, position in rows.all():
            result[coin_id] = position
        return result


async def test_an_empty_watchlist(user_client, market):
    response = await user_client.get(WATCHLIST)
    assert response.status_code == 200
    assert response.json() == {"items": [], "count": 0}
    assert response.headers["cache-control"] == "private, no-store"


async def test_the_watchlist_needs_an_account(client, market):
    assert (await client.get(WATCHLIST)).status_code == 401
    assert (await client.put(f"{WATCHLIST}/bitcoin")).status_code == 401


async def test_starring_is_idempotent_and_new_stars_go_to_the_end(user_client, market):
    first = await user_client.put(f"{WATCHLIST}/bitcoin")
    assert first.status_code == 201
    assert first.json()["items"] == [{"coinId": "bitcoin", "addedAt": "2026-12-13T12:00:30.000Z"}]
    await star_all(user_client, "ethereum", "solana")
    again = await user_client.put(f"{WATCHLIST}/bitcoin")  # a retried request
    assert again.status_code == 200
    assert coin_ids(again.json()) == ["bitcoin", "ethereum", "solana"]  # it kept its place
    assert again.json()["count"] == 3


async def test_top_puts_a_new_star_first_for_a_newest_first_phone(user_client, market):
    await star_all(user_client, "bitcoin", "ethereum")
    response = await user_client.put(f"{WATCHLIST}/solana", json={"position": "TOP"})
    assert coin_ids(response.json()) == ["solana", "bitcoin", "ethereum"]
    # TOP on a coin already starred: ignored, it keeps its place.
    response = await user_client.put(f"{WATCHLIST}/ethereum", json={"position": "TOP"})
    assert response.status_code == 200 and coin_ids(response.json()) == ["solana", "bitcoin", "ethereum"]


async def test_unknown_coins_and_bad_bodies(user_client, market):
    response = await user_client.put(f"{WATCHLIST}/bitcoin2")
    assert response.status_code == 404 and response.json()["code"] == "NOT_FOUND"
    response = await user_client.put(f"{WATCHLIST}/bitcoin", json={"position": "MIDDLE"})
    assert response.status_code == 422
    response = await user_client.put(f"{WATCHLIST}/bitcoin", json={"positon": "TOP"})  # misspelled
    assert response.status_code == 422


async def test_unstarring_is_idempotent(user_client, market):
    await star_all(user_client, "bitcoin", "ethereum")
    response = await user_client.delete(f"{WATCHLIST}/bitcoin")
    assert response.status_code == 200 and coin_ids(response.json()) == ["ethereum"]
    response = await user_client.delete(f"{WATCHLIST}/bitcoin")  # retried: still fine
    assert response.status_code == 200 and coin_ids(response.json()) == ["ethereum"]
    response = await user_client.delete(f"{WATCHLIST}/never-starred-coin")
    assert response.status_code == 200


async def test_a_move_changes_one_row(user_client, market):
    await star_all(user_client, "bitcoin", "ethereum", "solana", "cardano")
    before = await stored_positions()
    response = await user_client.post(f"{WATCHLIST}/cardano/move", json={"afterCoinId": "bitcoin"})
    assert response.status_code == 200
    assert coin_ids(response.json()) == ["bitcoin", "cardano", "ethereum", "solana"]
    after = await stored_positions()
    changed = []
    for coin_id in after:
        if after[coin_id] != before[coin_id]:
            changed.append(coin_id)
    assert changed == ["cardano"]  # the others kept their keys

    response = await user_client.post(f"{WATCHLIST}/solana/move", json={"afterCoinId": None})
    assert coin_ids(response.json()) == ["solana", "bitcoin", "cardano", "ethereum"]
    response = await user_client.post(f"{WATCHLIST}/solana/move", json={"afterCoinId": "ethereum"})
    assert coin_ids(response.json()) == ["bitcoin", "cardano", "ethereum", "solana"]


async def test_moves_to_where_a_coin_already_is_change_nothing(user_client, market):
    await star_all(user_client, "bitcoin", "ethereum", "solana")
    before = await stored_positions()
    for coin, after in (("ethereum", "bitcoin"), ("bitcoin", None), ("ethereum", "ethereum")):
        response = await user_client.post(f"{WATCHLIST}/{coin}/move", json={"afterCoinId": after})
        assert coin_ids(response.json()) == ["bitcoin", "ethereum", "solana"]
    assert await stored_positions() == before


async def test_move_errors(user_client, market):
    await star_all(user_client, "bitcoin", "ethereum")
    response = await user_client.post(f"{WATCHLIST}/solana/move", json={"afterCoinId": "bitcoin"})
    assert response.status_code == 404
    response = await user_client.post(f"{WATCHLIST}/bitcoin/move", json={"afterCoinId": "solana"})
    assert response.status_code == 422 and response.json()["code"] == "NOT_IN_WATCHLIST"
    response = await user_client.post(f"{WATCHLIST}/bitcoin/move", json={})  # afterCoinId is required (null = top)
    assert response.status_code == 422
    response = await user_client.post(f"{WATCHLIST}/bitcoin/move", json={"afterCoin": "ethereum"})
    assert response.status_code == 422


async def test_keys_that_grow_too_long_are_rebalanced(user_client, market):
    """Always dropping a coin right after the first one: each move adds a digit until the list is re-keyed."""
    coins = ["bitcoin", "ethereum", "solana", "cardano"]
    await star_all(user_client, *coins)
    longest = 0
    for round_ in range(200):
        mover = coins[2 + round_ % 2]  # solana / cardano, alternately, after bitcoin
        response = await user_client.post(f"{WATCHLIST}/{mover}/move", json={"afterCoinId": "bitcoin"})
        assert coin_ids(response.json())[:2] == ["bitcoin", mover]
        positions = await stored_positions()
        for position in positions.values():
            longest = max(longest, len(position))
    assert longest <= REBALANCE_LENGTH + 1  # never runs away (64 is the hard limit)


async def test_two_moves_into_equal_keys_rebalance_instead_of_failing(user_client, market):
    await star_all(user_client, "bitcoin", "ethereum", "solana")
    async with TestSessionLocal() as session:  # an import of the same gap from two phones could leave equal keys
        for item in (await session.execute(select(WatchlistItem))).scalars():
            item.position = "V"
        await session.commit()
    order = coin_ids((await user_client.get(WATCHLIST)).json())
    assert order == ["bitcoin", "ethereum", "solana"]  # ties broken by coin id
    response = await user_client.post(f"{WATCHLIST}/solana/move", json={"afterCoinId": "bitcoin"})
    assert response.status_code == 200
    assert coin_ids(response.json()) == ["bitcoin", "solana", "ethereum"]
    assert len(set((await stored_positions()).values())) == 3  # fresh distinct keys


async def test_the_limit(user_client, market, monkeypatch):
    monkeypatch.setattr(settings, "watchlist_max_items", 2)
    await star_all(user_client, "bitcoin", "ethereum")
    response = await user_client.put(f"{WATCHLIST}/solana")
    assert response.status_code == 422 and response.json()["code"] == "WATCHLIST_FULL"
    assert (await user_client.put(f"{WATCHLIST}/bitcoin")).status_code == 200  # re-starring is not "one more"


async def test_each_person_sees_only_their_own_list(user_client, client, market):
    await star_all(user_client, "bitcoin")
    await create_user("omar@example.com", name="Omar")
    async with make_client(bearer(await login(client, "omar@example.com"))) as omar:
        assert (await omar.get(WATCHLIST)).json()["count"] == 0
        await star_all(omar, "dogecoin")
        assert (await omar.delete(f"{WATCHLIST}/bitcoin")).status_code == 200  # Omar's DELETE touches Omar's list
    assert coin_ids((await user_client.get(WATCHLIST)).json()) == ["bitcoin"]


async def test_two_phones_starring_at_once_get_distinct_keys(user_client, client, market):
    """Without the per-person lock both requests read the same last key and write the same new one."""
    tokens = await login(client, "sara@example.com")
    async with make_client(bearer(tokens)) as second_phone:
        await star_all(user_client, "bitcoin")
        results = await asyncio.gather(
            user_client.put(f"{WATCHLIST}/ethereum"),
            second_phone.put(f"{WATCHLIST}/solana"),
            user_client.put(f"{WATCHLIST}/cardano"),
            second_phone.put(f"{WATCHLIST}/dogecoin"),
        )
    for response in results:
        assert response.status_code == 201
    positions = await stored_positions()
    assert len(positions) == 5 and len(set(positions.values())) == 5


# ------------------------------------------------------------------ import


async def test_the_import_keeps_the_phones_order_after_the_servers_own(user_client, market):
    await star_all(user_client, "bitcoin")
    response = await user_client.post(f"{WATCHLIST}/import", json={"items": [
        {"coinId": "solana", "addedAt": "2026-11-01T08:00:00Z"},
        {"coinId": "bitcoin"},
        {"coinId": "not-a-coin"},
        {"coinId": "ethereum", "addedAt": "2027-06-01T00:00:00Z"},  # a phone clock in the future
        {"coinId": "solana"},  # twice in one upload
    ]})
    assert response.status_code == 200
    body = response.json()
    assert coin_ids(body) == ["bitcoin", "solana", "ethereum"]
    assert (body["imported"], body["alreadyThere"]) == (2, 1)
    assert body["skipped"] == [{"coinId": "not-a-coin", "reason": "UNKNOWN_COIN"}]
    added = {}
    for item in body["items"]:
        added[item["coinId"]] = item["addedAt"]
    assert added["solana"] == "2026-11-01T08:00:00.000Z"  # the phone's own star date kept
    assert added["ethereum"] == "2026-12-13T12:00:30.000Z"  # the future became now

    again = (await user_client.post(f"{WATCHLIST}/import", json={"items": [{"coinId": "solana"}, {"coinId": "ethereum"}]})).json()
    assert (again["imported"], again["alreadyThere"]) == (0, 2)  # idempotent
    assert coin_ids(again) == ["bitcoin", "solana", "ethereum"]


async def test_the_import_stops_at_the_limit_and_says_which_were_left_out(user_client, market, monkeypatch):
    monkeypatch.setattr(settings, "watchlist_max_items", 3)
    await star_all(user_client, "bitcoin")
    body = (await user_client.post(f"{WATCHLIST}/import", json={"items": [
        {"coinId": "ethereum"}, {"coinId": "solana"}, {"coinId": "cardano"}, {"coinId": "dogecoin"},
    ]})).json()
    assert coin_ids(body) == ["bitcoin", "ethereum", "solana"]
    assert body["skipped"] == [{"coinId": "cardano", "reason": "WATCHLIST_FULL"},
                               {"coinId": "dogecoin", "reason": "WATCHLIST_FULL"}]


async def test_a_big_import_gets_short_keys(user_client, market):
    items = []
    for row in (await user_client.get(f"{API}/market/coins")).json()["coins"]:
        items.append({"coinId": row["id"]})
    body = (await user_client.post(f"{WATCHLIST}/import", json={"items": items})).json()
    assert body["imported"] == 32
    assert coin_ids(body) == [item["coinId"] for item in items]
    longest = max(len(position) for position in (await stored_positions()).values())
    assert longest <= 3  # bisected keys (keys_between), not a key per append


@pytest.mark.parametrize("body", [
    {"items": [{"coinId": "Bitcoin"}]},  # not a coin id's format
    {"items": [{"coinId": "bitcoin", "extra": 1}]},
    {"items": [{"coinId": "bitcoin"}] * 501},
    {},
])
async def test_import_validation(user_client, market, body):
    assert (await user_client.post(f"{WATCHLIST}/import", json=body)).status_code == 422


async def test_a_deleted_account_takes_its_watchlist_with_it(user_client, market):
    await star_all(user_client, "bitcoin")
    async with TestSessionLocal() as session:
        user = await session.scalar(select(User).where(User.email == "sara@example.com"))
        await session.delete(user)
        await session.commit()
        assert (await session.scalar(select(WatchlistItem.coin_id))) is None  # ON DELETE CASCADE
