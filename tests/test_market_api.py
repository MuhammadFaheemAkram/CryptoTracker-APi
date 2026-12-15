"""
GET /v1/market/coins and GET /v1/market/coins/{id}: public, ordered, money as
text, a coin without a price still listed, ETag + 304, public caching, and one
SQL statement per request.
"""

from decimal import Decimal

from sqlalchemy import delete, update

from app.core.config import settings
from app.models import Coin, LatestQuote
from tests.conftest import API, FROZEN_NOW, TestSessionLocal

COINS = f"{API}/market/coins"


async def change_rows(statement) -> None:
    async with TestSessionLocal() as session:
        await session.execute(statement)
        await session.commit()


# ------------------------------------------------------------------ the list


async def test_the_market_needs_no_login(client, market):
    response = await client.get(COINS)
    assert response.status_code == 200
    body = response.json()
    assert body["currency"] == "USD"
    assert len(body["coins"]) == 32


async def test_coins_come_in_rank_order(client, market):
    coins = (await client.get(COINS)).json()["coins"]
    ranks = []
    for coin in coins:
        ranks.append(coin["rank"])
    assert ranks == list(range(1, 33))
    assert coins[0]["id"] == "bitcoin"


async def test_one_coin_has_the_shape_the_apps_will_decode(client, market):
    bitcoin = (await client.get(COINS)).json()["coins"][0]
    assert bitcoin == {
        "id": "bitcoin",
        "symbol": "BTC",
        "name": "Bitcoin",
        "rank": 1,
        "marketCap": "1324500000000",
        "volume24h": "42180000000",
        "circulatingSupply": "19710000",
        "totalSupply": "21000000",
        "allTimeHigh": "73750.07",
        "sparkline7d": bitcoin["sparkline7d"],  # checked below
        "quote": {
            "price": "67240.5",
            "change24hPct": 2.41,
            "source": "seed",
            "updatedAt": "2026-12-13T12:00:30.000Z",
            "stale": False,
        },
    }
    assert len(bitcoin["sparkline7d"]) == 24
    assert bitcoin["sparkline7d"][-1] == 67240.5


async def test_money_is_text_and_exact_even_below_a_cent(client, market):
    coins = (await client.get(COINS)).json()["coins"]
    by_id = {}
    for coin in coins:
        by_id[coin["id"]] = coin
    # Not 2.41e-05, not "0.000024100000000000", not 0.0: the shortest exact text.
    assert by_id["shiba-inu"]["quote"]["price"] == "0.0000241"
    assert by_id["usd-coin"]["quote"]["price"] == "0.9999"
    for coin in coins:
        assert isinstance(coin["marketCap"], str)
        assert isinstance(coin["quote"]["price"], str)
        assert isinstance(coin["quote"]["change24hPct"], float | int)


async def test_a_coin_without_a_price_is_listed_with_a_null_quote(client, market):
    await change_rows(delete(LatestQuote).where(LatestQuote.coin_id == "solana"))
    coins = (await client.get(COINS)).json()["coins"]
    solana = None
    for coin in coins:
        if coin["id"] == "solana":
            solana = coin
    assert len(coins) == 32
    assert solana["quote"] is None


async def test_a_coin_with_no_fixed_supply_says_null_not_zero(client, market):
    await change_rows(update(Coin).where(Coin.id == "ethereum").values(total_supply=None))
    ethereum = (await client.get(f"{COINS}/ethereum")).json()["coin"]
    assert ethereum["totalSupply"] is None


async def test_a_coin_with_no_rank_goes_last_and_ties_keep_a_stable_order(client, market):
    await change_rows(update(Coin).where(Coin.id == "bitcoin").values(rank=None))
    await change_rows(update(Coin).where(Coin.id == "tether").values(rank=2))  # ties with ethereum
    coins = (await client.get(COINS)).json()["coins"]
    ids = []
    for coin in coins:
        ids.append(coin["id"])
    assert ids[-1] == "bitcoin"
    assert ids[:2] == ["ethereum", "tether"]  # rank 2 twice: by id


async def test_a_delisted_coin_leaves_the_list_but_keeps_its_page(client, market):
    """Someone who holds it must still see its name (Phase 6's portfolio)."""
    await change_rows(update(Coin).where(Coin.id == "vechain").values(is_listed=False))
    coins = (await client.get(COINS)).json()["coins"]
    assert len(coins) == 31
    response = await client.get(f"{COINS}/vechain")
    assert response.status_code == 200
    assert response.json()["coin"]["name"] == "VeChain"


async def test_an_empty_market_is_an_empty_list(client):
    response = await client.get(COINS)
    assert response.status_code == 200
    assert response.json() == {"currency": "USD", "coins": []}


async def test_the_list_is_one_sql_statement(client, market, query_counter):
    await client.get(COINS)  # warm the pool (pool_pre_ping adds a SELECT 1 on reuse)
    query_counter.reset()
    await client.get(COINS)
    market_statements = []
    for statement in query_counter.statements:
        if "FROM coins" in statement:
            market_statements.append(statement)
    assert len(market_statements) == 1
    assert "LEFT OUTER JOIN quotes_latest" in market_statements[0]


# ------------------------------------------------------------------ one coin


async def test_one_coin_by_id(client, market):
    response = await client.get(f"{COINS}/shiba-inu")
    assert response.status_code == 200
    body = response.json()
    assert body["currency"] == "USD"
    assert body["coin"]["symbol"] == "SHIB"
    assert body["coin"]["quote"]["price"] == "0.0000241"


async def test_an_unknown_coin_is_a_404_in_the_one_error_shape(client, market):
    response = await client.get(f"{COINS}/bitcoin2")
    assert response.status_code == 404
    body = response.json()
    assert body["code"] == "NOT_FOUND"
    assert "bitcoin2" in body["detail"]


async def test_odd_ids_are_404_or_422_never_500(client, market):
    assert (await client.get(f"{COINS}/BITCOIN")).status_code == 404  # ids are lower-case
    assert (await client.get(f"{COINS}/{'a' * 65}")).status_code == 422
    assert (await client.get(f"{COINS}/bit%00coin")).status_code in (404, 422)


# ------------------------------------------------------------------ caching


async def test_public_cache_header_on_the_market(client, market):
    for url in (COINS, f"{COINS}/bitcoin"):
        response = await client.get(url)
        assert response.headers["Cache-Control"] == f"public, max-age={settings.market_cache_seconds}"


async def test_etag_and_304(client, market):
    first = await client.get(COINS)
    etag = first.headers["ETag"]
    assert etag.startswith('"mk-')

    again = await client.get(COINS, headers={"If-None-Match": etag})
    assert again.status_code == 304
    assert again.content == b""
    assert again.headers["ETag"] == etag
    assert again.headers["Cache-Control"].startswith("public")

    # A proxy that weakened the tag (nginx does when it gzips) still gets a 304.
    weak = await client.get(COINS, headers={"If-None-Match": f"W/{etag}"})
    assert weak.status_code == 304
    other = await client.get(COINS, headers={"If-None-Match": '"mk-0000000000000000"'})
    assert other.status_code == 200


async def test_a_price_change_changes_the_etag(client, market, frozen_clock):
    before = (await client.get(COINS)).headers["ETag"]
    await change_rows(update(LatestQuote).where(LatestQuote.coin_id == "bitcoin").values(price=Decimal("67241")))
    after = await client.get(COINS, headers={"If-None-Match": before})
    assert after.status_code == 200
    assert after.headers["ETag"] != before


async def test_the_etag_changes_with_time_only_when_a_quote_turns_stale(client, market, frozen_clock):
    """
    Phase 3: `stale` depends on the time. The seed's quotes are dated 12:00:30
    (stale after 60 s). Before that the body is identical (same ETag); after
    it every quote says stale (a new ETag), and then it stays the same again.
    """
    first = await client.get(COINS)
    frozen_clock.set("2026-12-13T12:01:29Z")
    assert (await client.get(COINS)).headers["ETag"] == first.headers["ETag"]
    frozen_clock.set("2026-12-13T12:01:31Z")
    later = await client.get(COINS)
    assert later.headers["ETag"] != first.headers["ETag"]
    assert all(coin["quote"]["stale"] for coin in later.json()["coins"])
    frozen_clock.set("2026-12-14T08:00:00Z")
    assert (await client.get(COINS)).headers["ETag"] == later.headers["ETag"]


async def test_quote_times_are_utc_with_milliseconds(client, market):
    coin = (await client.get(f"{COINS}/bitcoin")).json()["coin"]
    assert coin["quote"]["updatedAt"] == FROZEN_NOW.strftime("%Y-%m-%dT%H:%M:%S.000Z")
