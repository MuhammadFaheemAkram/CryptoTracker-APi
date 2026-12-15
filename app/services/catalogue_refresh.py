"""
REFRESHING THE CATALOGUE FROM COINGECKO (Phase 3, the worker, every 5 min).

    GET /coins/markets?ids=<every coin we have>&sparkline=true   (ONE call for <= 250 coins)
        -> per coin: symbol, name, rank, market cap, volume, supply, ATH,
           7-day sparkline, and when CoinGecko last updated it

THE ID NEVER CHANGES; THE NAME AND SYMBOL MAY
CoinGecko is asked BY ID, so "render-token" is still render-token after
Render's symbol went from RNDR to RENDER. The refresh updates the symbol,
logs the rename, and reports it, so the worker refreshes coin_sources right
away (the new symbol finds RENDER-USD on Coinbase). Stars and holdings on
the phones point at the id and never notice.

THE LAST GOOD DATA IS KEPT
  - the whole call fails (network, 5xx, 429): nothing is touched; the API
    keeps serving the catalogue it has, and the next run (5 min) tries again;
  - CoinGecko doesn't return a coin: that coin keeps everything;
  - a field is null / negative / unreadable: that FIELD keeps its value.
    Except where null is the truth: rank (an unranked coin, like MATIC since
    its migration) and total_supply (no fixed supply) are written as given.

Coin data is display data: a market cap a few minutes old is fine; a market
cap of 0 because one call returned null is not.
"""

import logging
from dataclasses import dataclass, field
from datetime import datetime

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.domain.money import upstream_amount
from app.integrations.coingecko import CoinGeckoClient
from app.models import Coin

logger = logging.getLogger(__name__)


@dataclass
class CatalogueReport:
    updated: int = 0
    missing: list[str] = field(default_factory=list)
    renamed: list[str] = field(default_factory=list)  # "render-token: RNDR -> RENDER"

    def __str__(self) -> str:
        text = f"{self.updated} coins updated"
        if self.renamed:
            text = text + f", renamed: {'; '.join(self.renamed)}"
        if self.missing:
            text = text + f", not returned (kept): {', '.join(self.missing)}"
        return text


def parse_time(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        return None


def sparkline_of(entry: dict) -> list[float] | None:
    """The 7-day sparkline as display numbers (floats are fine for drawing), or None."""
    block = entry.get("sparkline_in_7d")
    if not isinstance(block, dict):
        return None
    points = block.get("price")
    if not isinstance(points, list) or len(points) == 0:
        return None
    result = []
    for point in points:
        amount = upstream_amount(point)
        if amount is None:
            return None
        result.append(float(amount))
    return result


def apply_market_entry(coin: Coin, entry: dict) -> str | None:
    """CoinGecko's entry -> the coin's columns. Returns "OLD -> NEW" when the symbol changed."""
    renamed = None
    symbol = entry.get("symbol")
    if isinstance(symbol, str) and symbol.strip():
        symbol = symbol.strip().upper()[:20]
        if symbol != coin.symbol:
            renamed = f"{coin.symbol} -> {symbol}"
            coin.symbol = symbol
    name = entry.get("name")
    if isinstance(name, str) and name.strip():
        coin.name = name.strip()[:100]

    rank = entry.get("market_cap_rank")
    if rank is None or (isinstance(rank, int) and not isinstance(rank, bool) and rank >= 1):
        coin.rank = rank  # None is the truth for an unranked coin

    for column, key in [
        ("market_cap", "market_cap"),
        ("volume_24h", "total_volume"),
        ("circulating_supply", "circulating_supply"),
        ("all_time_high", "ath"),
    ]:
        amount = upstream_amount(entry.get(key))
        if amount is not None:
            setattr(coin, column, amount)

    if "total_supply" in entry:
        raw = entry.get("total_supply")
        if raw is None:
            coin.total_supply = None  # no fixed supply: a real answer
        else:
            amount = upstream_amount(raw)
            if amount is not None:
                coin.total_supply = amount

    # Phase 5: once our own hourly candles draw the sparkline, CoinGecko's
    # is no longer written over it (it stays the fallback until then).
    sparkline = sparkline_of(entry)
    if sparkline is not None and coin.sparkline_source != "candles":
        coin.sparkline_7d = sparkline
        coin.sparkline_source = "coingecko"
    updated = parse_time(entry.get("last_updated"))
    if updated is not None:
        coin.market_data_at = updated
    return renamed


async def refresh_catalogue(db: AsyncSession, coingecko: CoinGeckoClient) -> CatalogueReport:
    """Raises CoinGeckoError when the call fails (and changes nothing)."""
    coins = {}
    for coin in await db.scalars(select(Coin).order_by(Coin.id)):
        coins[coin.id] = coin
    entries = await coingecko.markets(list(coins))

    report = CatalogueReport()
    seen = set()
    for entry in entries:
        coin = coins.get(entry.get("id"))
        if coin is None:
            continue
        seen.add(coin.id)
        renamed = apply_market_entry(coin, entry)
        if renamed is not None:
            report.renamed.append(f"{coin.id}: {renamed}")
            logger.info("Coin renamed: %s %s (the id stays)", coin.id, renamed)
        report.updated = report.updated + 1
    for coin_id in coins:
        if coin_id not in seen:
            report.missing.append(coin_id)
    await db.commit()
    return report
