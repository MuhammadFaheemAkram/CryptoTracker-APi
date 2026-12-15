"""
WHICH SOURCE GIVES WHICH COIN ITS PRICE? (Phase 3) Pure: no I/O.

    plan_sources(coins, coinbase_products)
        -> for every coin:   ("coingecko", its id, priority 2)      always
           and, if Coinbase trades it against USD:
                             ("coinbase", "BTC-USD", priority 1)

MATCHED BY THE COIN'S CURRENT SYMBOL
Coinbase knows coins by symbol (BTC), we know them by id (bitcoin). The
symbol comes from the catalogue, which the worker refreshes from CoinGecko,
so a rename is followed by itself: Render's symbol became RENDER, the next
refresh maps render-token to RENDER-USD (RNDR-USD is delisted).

A Coinbase product counts only when it really trades:
    quote_currency "USD", status "online", trading_disabled false,
    cancel_only false (cancel-only = no new trades = no new prices)

Measured on 2026-12-14, the seed's 32 coins: 26 match. No match:
    usd-coin        Coinbase has no USDC-USD (it treats USDC as dollars)
    tron, leo-token not on Coinbase
    dai             DAI-USD delisted
    matic-network   MATIC-USD delisted (POL-USD is a different coin)
    render-token    until its symbol is refreshed (RNDR -> RENDER)

THE RISK: two coins sharing a symbol. Not the case for these 32 (they are
the top of the market, and Coinbase lists the well-known ones). The guard is
coin_sources.enabled: a human turns a wrong match off and the worker never
turns it back on (app/services/sources_refresh.py).
"""

from dataclasses import dataclass

VENUE_COINBASE = "coinbase"
VENUE_COINGECKO = "coingecko"
PRIORITY_EXCHANGE = 1
PRIORITY_POLLED = 2


@dataclass(frozen=True)
class PlannedSource:
    coin_id: str
    venue: str
    product_id: str
    priority: int


def tradable_usd_products(products: list[dict]) -> dict[str, str]:
    """Coinbase's product list -> {base symbol: product id} for live USD pairs only."""
    result = {}
    for product in products:
        if product.get("quote_currency") != "USD":
            continue
        if product.get("status") != "online":
            continue
        if product.get("trading_disabled") or product.get("cancel_only"):
            continue
        base = product.get("base_currency")
        product_id = product.get("id")
        if isinstance(base, str) and isinstance(product_id, str):
            result[base.upper()] = product_id
    return result


def plan_sources(coins: list[tuple[str, str]], products: list[dict]) -> list[PlannedSource]:
    """`coins`: (coin id, current symbol). Every coin gets CoinGecko; the matched ones Coinbase too."""
    by_symbol = tradable_usd_products(products)
    planned = []
    for coin_id, symbol in coins:
        product_id = by_symbol.get(symbol.upper())
        if product_id is not None:
            planned.append(PlannedSource(coin_id, VENUE_COINBASE, product_id, PRIORITY_EXCHANGE))
        planned.append(PlannedSource(coin_id, VENUE_COINGECKO, coin_id, PRIORITY_POLLED))
    return planned
