"""
The starting market (app/services/market_seed.py): the seed file keeps the
apps' rules, a broken seed is refused whole, and loading it twice (or after
prices moved) changes nothing.
"""

import copy
import json
from decimal import Decimal

import pytest
from sqlalchemy import func, select, update

from app.models import Coin, LatestQuote
from app.services.market_seed import SEED_FILE, SeedFileError, check_seed, load_seed_file, parse_seed_coin, seed_market
from tests.conftest import FROZEN_NOW


def raw_seed() -> list[dict]:
    with open(SEED_FILE, encoding="utf-8") as file:
        return json.load(file)["coins"]


def checked(raw_coins: list[dict]) -> None:
    coins = []
    for raw in raw_coins:
        coins.append(parse_seed_coin(raw))
    check_seed(coins)


# ------------------------------------------------------------------ the file


def test_the_seed_file_is_the_apps_market():
    coins = load_seed_file()
    assert len(coins) == 32
    assert coins[0].id == "bitcoin"
    assert coins[0].symbol == "BTC"  # upper-cased once, here
    assert coins[0].price == Decimal("67240.50")
    ids = set()
    for coin in coins:
        ids.add(coin.id)
    # The renamed tokens keep their old ids (see app/models/coin.py).
    assert "matic-network" in ids
    assert "render-token" in ids


def test_the_seed_has_the_cases_that_break_formatting():
    """The apps' CoinSeedTest reasons: a sub-cent coin, stablecoins at $1, coins above $1,000."""
    by_id = {}
    for coin in load_seed_file():
        by_id[coin.id] = coin
    assert by_id["shiba-inu"].price < Decimal("0.0001")
    assert abs(by_id["tether"].price - 1) < Decimal("0.01")
    assert abs(by_id["usd-coin"].price - 1) < Decimal("0.01")
    assert by_id["bitcoin"].price > 1000


def test_shib_has_androids_rebuilt_sparkline_not_the_flat_one():
    """The iOS seed's SHIB week is 24 copies of 2.41e-05: refused by the 'repeated number' rule."""
    coins = raw_seed()
    flat = copy.deepcopy(coins)
    for raw in flat:
        if raw["id"] == "shiba-inu":
            raw["sparkline_7d"] = [2.41e-05] * 24
    checked(coins)
    with pytest.raises(SeedFileError, match="shiba-inu: the sparkline is one repeated number"):
        checked(flat)


@pytest.mark.parametrize(
    "field, value, message",
    [
        ("current_price", "0", "the price must be above zero"),
        ("current_price", 67240.5, "must be an amount as text"),
        ("all_time_high", "1", "the all-time high is below the price"),
        ("circulating_supply", "99999999", "more coins circulate than exist"),
        ("sparkline_7d", [1.0], "at least 2 points"),
        ("sparkline_7d", [66000.0, 67000.0], "must end at the price"),
    ],
)
def test_a_broken_coin_is_refused_with_its_name(field, value, message):
    coins = raw_seed()
    coins[0][field] = value  # bitcoin
    with pytest.raises(SeedFileError, match=f"bitcoin: .*{message}"):
        checked(coins)


def test_duplicate_ids_and_gaps_in_ranks_are_refused():
    twice = raw_seed()
    twice[1]["id"] = "bitcoin"
    with pytest.raises(SeedFileError, match="the id appears twice"):
        checked(twice)

    gap = raw_seed()
    gap[-1]["market_cap_rank"] = 99
    with pytest.raises(SeedFileError, match="ranks must be exactly"):
        checked(gap)


# ---------------------------------------------------------------- loading


async def test_seed_market_loads_every_coin_and_price(db):
    assert await seed_market(db) == 32
    assert await db.scalar(select(func.count()).select_from(Coin)) == 32
    quote = await db.get(LatestQuote, "bitcoin")
    assert quote.price == Decimal("67240.5")
    assert quote.source == "seed"
    assert quote.quoted_at == FROZEN_NOW
    # No float sneaked in on the way: the database hands back Decimal.
    assert isinstance(quote.price, Decimal)
    assert isinstance((await db.get(Coin, "bitcoin")).market_cap, Decimal)


async def test_seeding_again_never_puts_an_old_price_back(db):
    """Once a coin exists, the seed isn't its owner any more (Phase 2's ingester is)."""
    await seed_market(db)
    await db.execute(update(LatestQuote).where(LatestQuote.coin_id == "bitcoin").values(price=Decimal("70000")))
    await db.commit()

    assert await seed_market(db) == 0
    db.expire_all()
    assert (await db.get(LatestQuote, "bitcoin")).price == Decimal("70000")
    assert await db.scalar(select(func.count()).select_from(LatestQuote)) == 32
