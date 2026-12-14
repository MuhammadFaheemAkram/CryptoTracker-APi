"""
Which feed does the leader run? (settings.market_feed)

    simulated   the apps' random walk (Phase 2)
    coinbase    an exchange's live prices (Phase 3)

A feed is built FRESH every time a process starts leading, from the latest
prices it has (MarketState): a new leader continues the market from where
the old one left it, not from the seed.
"""

import random

from app.core.config import settings
from app.ingester.quote_store import CatalogueCoin
from app.market.simulated_feed import SimulatedFeed, simulated_coin
from app.market.state import MarketState
from app.market.ticks import MarketFeed


def build_simulated_feed(catalogue: list[CatalogueCoin], state: MarketState, step_seconds: float, seed: int | None) -> SimulatedFeed:
    coins = []
    for entry in catalogue:
        quote = state.quotes.get(entry.coin_id)
        price = None
        change = 0.0
        if quote is not None:
            price = quote.price
            change = quote.change_24h_pct
        coin = simulated_coin(entry.coin_id, entry.sparkline_7d, price, change)
        if coin is not None:
            coins.append(coin)
    return SimulatedFeed(coins, step_seconds=step_seconds, rng=random.Random(seed))


def build_feed(catalogue: list[CatalogueCoin], state: MarketState) -> MarketFeed:
    if settings.market_feed == "simulated":
        return build_simulated_feed(catalogue, state, settings.sim_step_ms / 1000, settings.sim_seed)
    raise ValueError(f"Unknown MARKET_FEED '{settings.market_feed}' (Phase 2 has: simulated).")
