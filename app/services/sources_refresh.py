"""
REFRESHING coin_sources (Phase 3, the worker, every 30 min and at start).

    Coinbase's product list  +  each coin's current symbol
        -> plan_sources() (app/market/sources.py)
        -> coin_sources: rows added, product ids updated, dead mappings removed

The leading ingester re-reads coin_sources every catalogue_check_seconds and
rebuilds its feeds when they changed, so a new mapping goes live within a
minute, with no restart.

A HUMAN'S "NO" STICKS
An existing row's `enabled` is never changed here: if someone turned off a
wrong match (two coins with one symbol), the next refresh updates the row's
product id if it must, but leaves it off.
"""

import logging
from dataclasses import dataclass

from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core import clock
from app.market.sources import plan_sources
from app.models import Coin, CoinSource

logger = logging.getLogger(__name__)


@dataclass
class SourcesReport:
    added: int = 0
    changed: int = 0
    removed: int = 0
    coinbase: int = 0  # coins with a Coinbase product after the refresh

    def __str__(self) -> str:
        return f"{self.coinbase} coins on Coinbase; {self.added} added, {self.changed} changed, {self.removed} removed"


async def refresh_sources(db: AsyncSession, products: list[dict]) -> SourcesReport:
    coins = []
    for coin_id, symbol in await db.execute(select(Coin.id, Coin.symbol).where(Coin.is_listed.is_(True))):
        coins.append((coin_id, symbol))
    planned = {}
    for source in plan_sources(coins, products):
        planned[(source.coin_id, source.venue)] = source

    existing = {}
    for row in await db.scalars(select(CoinSource)):
        existing[(row.coin_id, row.venue)] = row

    report = SourcesReport()
    now = clock.utc_now()
    for key, source in planned.items():
        row = existing.get(key)
        if row is None:
            db.add(CoinSource(coin_id=source.coin_id, venue=source.venue, product_id=source.product_id, priority=source.priority, updated_at=now))
            report.added = report.added + 1
            logger.info("Source added: %s <- %s %s", source.coin_id, source.venue, source.product_id)
        elif row.product_id != source.product_id or row.priority != source.priority:
            logger.info("Source changed: %s %s %s -> %s", source.coin_id, source.venue, row.product_id, source.product_id)
            row.product_id = source.product_id
            row.priority = source.priority
            row.updated_at = now
            report.changed = report.changed + 1
        if source.venue == "coinbase":
            report.coinbase = report.coinbase + 1

    for key, row in existing.items():
        if key not in planned:
            logger.info("Source removed: %s %s %s", row.coin_id, row.venue, row.product_id)
            await db.execute(delete(CoinSource).where(CoinSource.coin_id == row.coin_id, CoinSource.venue == row.venue))
            report.removed = report.removed + 1
    await db.commit()
    return report
