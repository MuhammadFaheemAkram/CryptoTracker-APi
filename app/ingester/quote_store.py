"""
The leader's PostgreSQL side: what it reads when it starts leading, and the
durable copy of the market it writes every few seconds.

    load_catalogue()   the listed coins and their 7-day sparklines
    load_quotes()      quotes_latest + the highest seq in it
    save_quotes()      one INSERT ... ON CONFLICT DO UPDATE for every moved coin

Everything runs on the LEADER'S OWN CONNECTION (the one holding the lock,
app/ingester/leader.py): a process that has lost the lock has lost that
connection too, so it can't write here any more.

WHY WRITE PRICES TO POSTGRESQL AT ALL, IF REDIS HAS THEM?
  - Redis can be emptied (a restart without persistence, a FLUSHDB): a new
    leader then starts from prices a few seconds old, not from the seed.
  - When Redis is down, the API still has prices (a few seconds older).
  - Every 5 s, not every tick: 32 rows in one statement every 5 s is
    nothing for PostgreSQL; one statement per tick would be thousands per
    second of writes that nobody reads.

NEVER BACKWARDS
The upsert only replaces a row with a NEWER quote (`WHERE quotes_latest.quoted_at
<= excluded.quoted_at`). A slow write that lands after a newer one, or a
zombie leader's last write, can't put an older price back.
"""

from dataclasses import dataclass

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert

from app.ingester.leader import LeaderLock
from app.market.state import LiveQuote
from app.models import Coin, LatestQuote


@dataclass(frozen=True)
class CatalogueCoin:
    coin_id: str
    sparkline_7d: list[float]


async def load_catalogue(lock: LeaderLock) -> list[CatalogueCoin]:
    """The coins the market follows: the LISTED ones, by rank."""
    statement = (
        select(Coin.id, Coin.sparkline_7d)
        .where(Coin.is_listed.is_(True))
        .order_by(Coin.rank.asc().nulls_last(), Coin.id)
    )
    coins = []
    for coin_id, sparkline in await lock.fetch_all(statement):
        coins.append(CatalogueCoin(coin_id=coin_id, sparkline_7d=list(sparkline or [])))
    return coins


async def load_quotes(lock: LeaderLock) -> tuple[dict[str, LiveQuote], int]:
    """Every saved quote, and the highest seq among them (the new leader's floor)."""
    # Columns, not the LatestQuote entity: this is a plain CONNECTION (no ORM
    # session), which returns rows of columns, never mapped objects.
    statement = select(
        LatestQuote.coin_id,
        LatestQuote.price,
        LatestQuote.change_24h_pct,
        LatestQuote.source,
        LatestQuote.quoted_at,
        LatestQuote.received_at,
        LatestQuote.seq,
    )
    quotes = {}
    highest_seq = 0
    for row in await lock.fetch_all(statement):
        quotes[row.coin_id] = LiveQuote(
            coin_id=row.coin_id,
            price=row.price,
            change_24h_pct=row.change_24h_pct,
            source=row.source,
            quoted_at=row.quoted_at,
            received_at=row.received_at,
        )
        if row.seq > highest_seq:
            highest_seq = row.seq
    return quotes, highest_seq


async def highest_saved_seq(lock: LeaderLock) -> int:
    return int(await lock.scalar(select(func.coalesce(func.max(LatestQuote.seq), 0))))


async def save_quotes(lock: LeaderLock, quotes: list[LiveQuote], seq: int) -> None:
    """One multi-row upsert for every moved coin (nothing at all when nothing moved)."""
    if len(quotes) == 0:
        return
    rows = []
    for quote in quotes:
        rows.append(
            {
                "coin_id": quote.coin_id,
                "price": quote.price,
                "change_24h_pct": quote.change_24h_pct,
                "source": quote.source,
                "quoted_at": quote.quoted_at,
                "received_at": quote.received_at,
                "seq": seq,
            }
        )
    statement = insert(LatestQuote).values(rows)
    statement = statement.on_conflict_do_update(
        index_elements=[LatestQuote.coin_id],
        set_={
            "price": statement.excluded.price,
            "change_24h_pct": statement.excluded.change_24h_pct,
            "source": statement.excluded.source,
            "quoted_at": statement.excluded.quoted_at,
            "received_at": statement.excluded.received_at,
            "seq": statement.excluded.seq,
        },
        where=LatestQuote.quoted_at <= statement.excluded.quoted_at,
    )
    await lock.execute(statement)
