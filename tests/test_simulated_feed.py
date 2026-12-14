"""
The simulated market (app/market/simulated_feed.py): the apps' random walk,
ported. Pure functions and a seeded random generator, so most tests need
neither a clock nor a database.
"""

import asyncio
import random
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from app.market.simulated_feed import (
    DEFAULT_VOLATILITY,
    MAX_VOLATILITY,
    MIN_PRICE,
    MIN_VOLATILITY,
    SimulatedFeed,
    baseline_of,
    next_price,
    round_price,
    simulated_coin,
    volatility_of,
)
from app.services.market_seed import load_seed_file

MOMENT = datetime(2026, 12, 13, 12, 0, 30, tzinfo=UTC)


def seed_coin(coin_id: str):
    for coin in load_seed_file():
        if coin.id == coin_id:
            return coin
    raise AssertionError(coin_id)


def walker(coin_id: str):
    coin = seed_coin(coin_id)
    return simulated_coin(coin.id, coin.sparkline_7d, coin.price, coin.change_24h_pct)


# --- Volatility (PriceSeed.kt's volatilityOf) ----------------------------------


def test_volatility_is_the_mean_relative_step_of_the_coins_own_week():
    # The values Android's docs quote: Bitcoin ~0.29 %, Solana ~0.88 % (clamped).
    assert volatility_of(seed_coin("bitcoin").sparkline_7d) == pytest.approx(0.00289, abs=0.00001)
    assert volatility_of(seed_coin("solana").sparkline_7d) == MAX_VOLATILITY
    assert volatility_of([100.0, 100.2, 100.0]) == pytest.approx((0.002 + 0.2 / 100.2) / 2)


def test_stablecoins_and_flat_weeks_are_clamped_up_so_they_still_tick():
    for coin_id in ["tether", "usd-coin", "dai"]:
        assert volatility_of(seed_coin(coin_id).sparkline_7d) == MIN_VOLATILITY
    assert volatility_of([2.41e-05] * 24) == MIN_VOLATILITY  # iOS's flat SHIB week


def test_no_usable_history_gets_the_default():
    assert volatility_of([]) == DEFAULT_VOLATILITY
    assert volatility_of([5.0]) == DEFAULT_VOLATILITY
    assert volatility_of([0.0, 0.0, 0.0]) == DEFAULT_VOLATILITY  # no step from zero has a size


# --- The baseline (the price 24 hours ago) --------------------------------------


def test_the_baseline_is_the_price_the_24h_change_implies():
    assert baseline_of(Decimal("125"), 25.0) == Decimal("100")
    assert baseline_of(Decimal("80"), -20.0) == Decimal("100")
    assert baseline_of(Decimal("67240.5"), 0.0) == Decimal("67240.5")


def test_a_coin_down_100_percent_keeps_its_price_as_the_baseline():
    assert baseline_of(Decimal("5"), -100.0) == Decimal("5")
    assert baseline_of(Decimal("5"), -150.0) == Decimal("5")


# --- Prices on a grid -------------------------------------------------------------


def test_prices_are_exact_decimals_with_7_significant_digits():
    assert round_price(67240.537123) == Decimal("67240.54")
    assert round_price(0.000024123456) == Decimal("0.00002412346")
    assert round_price(1.00086634) == Decimal("1.000866")
    assert round_price(123456789.987) == Decimal("123456800")


def test_a_price_never_reaches_zero_or_leaves_the_column():
    assert round_price(1e-12) == MIN_PRICE
    assert round_price(0.0) == MIN_PRICE
    assert round_price(-3.0) == MIN_PRICE
    assert round_price(float("nan")) == MIN_PRICE
    tiny = round_price(1.23456789e-8)
    assert tiny == Decimal("0.00000001234568")
    assert -tiny.as_tuple().exponent <= 18


# --- The walk ---------------------------------------------------------------------


def test_the_same_seed_gives_the_same_market():
    first = []
    second = []
    for results, rng in [(first, random.Random(7)), (second, random.Random(7))]:
        price = Decimal("67240.5")
        for _ in range(50):
            price = next_price(price, 67240.5, 0.0029, rng)
            results.append(price)
    assert first == second
    assert first[0] == Decimal("67171.80")  # pinned: a change to the walk shows up here


def test_the_walk_is_pulled_back_so_tether_stays_a_stablecoin():
    """Android's first version put Tether at $1.11. 20,000 steps here stay within 0.5 %."""
    for coin_id, limit in [("tether", 0.005), ("bitcoin", 0.05), ("shiba-inu", 0.05)]:
        coin = walker(coin_id)
        rng = random.Random(42)
        lowest = highest = float(coin.price)
        for _ in range(20_000):
            coin.price = next_price(coin.price, coin.anchor, coin.volatility, rng)
            lowest = min(lowest, float(coin.price))
            highest = max(highest, float(coin.price))
        assert lowest > coin.anchor * (1 - limit), coin_id
        assert highest < coin.anchor * (1 + limit), coin_id
        assert lowest < highest  # and it did move


def test_without_the_pull_the_walk_wanders_off():
    """The reason REVERSION exists: the same shocks with no pull drift much further."""
    coin = walker("bitcoin")
    rng = random.Random(42)
    price = float(coin.price)
    furthest = 0.0
    for _ in range(20_000):
        price = price * (1 + rng.uniform(-coin.volatility, coin.volatility))
        furthest = max(furthest, abs(price / coin.anchor - 1))
    assert furthest > 0.10


# --- Starting a coin ----------------------------------------------------------------


def test_a_coin_continues_from_its_latest_price_with_the_seed_as_its_anchor():
    coin = simulated_coin("bitcoin", [66000.0, 67240.5], Decimal("68000"), 1.5)
    assert coin.price == Decimal("68000")
    assert coin.anchor == 67240.5
    assert coin.baseline == baseline_of(Decimal("68000"), 1.5)


def test_a_coin_with_no_price_starts_at_its_anchor_and_one_with_nothing_is_skipped():
    fresh = simulated_coin("newcoin", [1.0, 2.5], None, 0.0)
    assert fresh.price == Decimal("2.5")
    assert fresh.baseline == Decimal("2.5")
    assert simulated_coin("ghost", [], None, 0.0) is None
    no_history = simulated_coin("nohistory", [], Decimal("3"), 0.0)
    assert no_history.anchor == 3.0
    assert no_history.volatility == DEFAULT_VOLATILITY


# --- The feed ---------------------------------------------------------------------


def test_one_step_moves_every_coin_once_at_one_time_with_its_baseline():
    coins = [walker("bitcoin"), walker("tether"), walker("shiba-inu")]
    feed = SimulatedFeed(coins, step_seconds=1.0, rng=random.Random(1), now=lambda: MOMENT)
    ticks = feed.step()
    assert [tick.coin_id for tick in ticks] == ["bitcoin", "tether", "shiba-inu"]
    for tick, coin in zip(ticks, coins, strict=True):
        assert tick.exchange_time == MOMENT
        assert tick.source == "simulated"
        assert tick.open_24h == coin.baseline
        assert tick.price == coin.price  # the coin remembers where it went


def test_shib_moves_on_the_server():
    """iOS's flat SHIB week and its $0.0001 floor don't exist here (docs/PHASE_2_SUMMARY.md)."""
    feed = SimulatedFeed([walker("shiba-inu")], step_seconds=1.0, rng=random.Random(3), now=lambda: MOMENT)
    prices = set()
    for _ in range(20):
        prices.add(feed.step()[0].price)
    assert len(prices) > 10
    for price in prices:
        assert Decimal("0.00002") < price < Decimal("0.00003")


async def test_ticks_come_one_step_at_a_time_on_a_fixed_schedule():
    """5 steps of 20 ms take ~100 ms: start + n * step, not n * (step + work)."""
    feed = SimulatedFeed([walker("bitcoin"), walker("ethereum")], step_seconds=0.02, rng=random.Random(1), now=lambda: MOMENT)
    loop = asyncio.get_running_loop()
    started = loop.time()
    received = []
    async for tick in feed.ticks():
        received.append(tick)
        if len(received) == 10:
            break
    elapsed = loop.time() - started
    assert [tick.coin_id for tick in received[:4]] == ["bitcoin", "ethereum", "bitcoin", "ethereum"]
    assert 0.095 <= elapsed < 0.15
