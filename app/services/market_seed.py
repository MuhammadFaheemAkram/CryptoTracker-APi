"""
THE STARTING MARKET: the apps' own 32 coins, loaded into PostgreSQL.

    app/data/coins_seed.json  --load_seed_file()-->  [SeedCoin, ...]  --seed_market()-->  coins + quotes_latest

Where the file came from (2026-12-13): the iOS app's coins_seed.json (money
as exact text), with ONE change: SHIB's 7-day sparkline taken from the
Android app. iOS still has the old series, rounded to 3 significant figures
until all 24 points were the same number; Android's docs call that out as a
bug (a flat week gives the simulated ticker a volatility of zero, so SHIB
never moves) and rebuilt it at 7 figures. Every other value is identical in
both apps (checked number by number while building this file).

WHY THE SAME COINS AND IDS AS THE APPS
The apps have stored coin ids in their watchlists and holdings since their
Phase 4. Keeping the same 32 ids means a phone's existing stars still point
at real coins when it starts talking to this server (7A).

From Phase 3 the catalogue refresher (CoinGecko) keeps these rows current;
the seed is only where an empty database starts.

The checks below are the apps' own CoinSeedTest rules, because the same
mistakes would hurt here: a sub-cent coin that formats as $0.00, an
all-time high below the price, a sparkline that doesn't end at the price.
"""

import json
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core import clock
from app.domain.money import parse_decimal_text
from app.models import Coin, LatestQuote

SEED_FILE = Path(__file__).resolve().parent.parent / "data" / "coins_seed.json"
SEED_SOURCE = "seed"


class SeedFileError(ValueError):
    """The seed file breaks a rule. The message names the coin and the rule."""


@dataclass(frozen=True)
class SeedCoin:
    """One coin of the seed file, parsed and checked (money as Decimal)."""

    id: str
    symbol: str
    name: str
    rank: int
    price: Decimal
    change_24h_pct: float
    market_cap: Decimal
    volume_24h: Decimal
    circulating_supply: Decimal
    total_supply: Decimal | None
    all_time_high: Decimal
    sparkline_7d: list[float]


def _money(raw: dict, field: str, coin_id: str) -> Decimal:
    try:
        return parse_decimal_text(raw[field])
    except (KeyError, ValueError) as error:
        raise SeedFileError(f"{coin_id}: {field} must be an amount as text ({error})") from error


def parse_seed_coin(raw: dict) -> SeedCoin:
    """One JSON object -> a SeedCoin. Raises SeedFileError with the reason."""
    coin_id = raw.get("id")
    if not isinstance(coin_id, str):
        raise SeedFileError(f"a coin without a text id: {raw!r:.80}")

    total_supply = None
    if raw.get("total_supply") is not None:
        total_supply = _money(raw, "total_supply", coin_id)

    sparkline = []
    for point in raw.get("sparkline_7d", []):
        sparkline.append(float(point))

    return SeedCoin(
        id=coin_id,
        symbol=str(raw["symbol"]).upper(),
        name=str(raw["name"]),
        rank=int(raw["market_cap_rank"]),
        price=_money(raw, "current_price", coin_id),
        change_24h_pct=float(raw["price_change_percentage_24h"]),
        market_cap=_money(raw, "market_cap", coin_id),
        volume_24h=_money(raw, "total_volume", coin_id),
        circulating_supply=_money(raw, "circulating_supply", coin_id),
        total_supply=total_supply,
        all_time_high=_money(raw, "all_time_high", coin_id),
        sparkline_7d=sparkline,
    )


def check_seed(coins: list[SeedCoin]) -> None:
    """The rules every seed must keep (the apps' CoinSeedTest, plus ours)."""
    if len(coins) == 0:
        raise SeedFileError("the seed has no coins")

    seen_ids = set()
    seen_ranks = set()
    for coin in coins:
        if coin.id in seen_ids:
            raise SeedFileError(f"{coin.id}: the id appears twice")
        seen_ids.add(coin.id)
        if coin.rank in seen_ranks:
            raise SeedFileError(f"{coin.id}: rank {coin.rank} appears twice")
        seen_ranks.add(coin.rank)

        if coin.price <= 0:
            raise SeedFileError(f"{coin.id}: the price must be above zero")
        if coin.all_time_high < coin.price:
            raise SeedFileError(f"{coin.id}: the all-time high is below the price")
        if coin.total_supply is not None and coin.circulating_supply > coin.total_supply:
            raise SeedFileError(f"{coin.id}: more coins circulate than exist")
        if len(coin.sparkline_7d) < 2:
            raise SeedFileError(f"{coin.id}: the sparkline needs at least 2 points")
        # The row's little chart must end where its price is, or the two
        # disagree on screen (compared as text, so 2.41e-05 == "0.0000241").
        if Decimal(str(coin.sparkline_7d[-1])) != coin.price:
            raise SeedFileError(f"{coin.id}: the sparkline must end at the price")
        # A completely flat week is the SHIB bug (see the module docstring).
        if len(set(coin.sparkline_7d)) == 1:
            raise SeedFileError(f"{coin.id}: the sparkline is one repeated number")

    expected_ranks = set(range(1, len(coins) + 1))
    if seen_ranks != expected_ranks:
        raise SeedFileError(f"ranks must be exactly 1..{len(coins)}")


def load_seed_file(path: Path = SEED_FILE) -> list[SeedCoin]:
    """Read, parse and check the seed. Fails loudly: a bad seed must never be half-loaded."""
    with open(path, encoding="utf-8") as file:
        document = json.load(file)
    coins = []
    for raw in document["coins"]:
        coins.append(parse_seed_coin(raw))
    check_seed(coins)
    return coins


async def seed_market(db: AsyncSession, coins: list[SeedCoin] | None = None) -> int:
    """
    Insert the seed coins and their opening prices. Returns how many coins
    were NEW. Running it again changes nothing.

    ON CONFLICT DO NOTHING, not "update": once a coin exists, the seed is no
    longer its owner. From Phase 2 the ingester owns its price, from Phase 3
    the catalogue refresher owns its metadata; re-running the seed must
    never put a December price back.

    Commits (one transaction: all the coins or none).
    """
    if coins is None:
        coins = load_seed_file()
    quoted_at = clock.utc_now()

    coin_rows = []
    quote_rows = []
    for coin in coins:
        coin_rows.append(
            {
                "id": coin.id,
                "symbol": coin.symbol,
                "name": coin.name,
                "rank": coin.rank,
                "market_cap": coin.market_cap,
                "volume_24h": coin.volume_24h,
                "circulating_supply": coin.circulating_supply,
                "total_supply": coin.total_supply,
                "all_time_high": coin.all_time_high,
                "sparkline_7d": coin.sparkline_7d,
            }
        )
        quote_rows.append(
            {
                "coin_id": coin.id,
                "price": coin.price,
                "change_24h_pct": coin.change_24h_pct,
                "source": SEED_SOURCE,
                "quoted_at": quoted_at,
                "received_at": quoted_at,
                "seq": 0,  # before any market batch
            }
        )

    # RETURNING id lists only the rows really inserted (a conflict returns nothing).
    inserted = await db.scalars(
        insert(Coin).values(coin_rows).on_conflict_do_nothing(index_elements=["id"]).returning(Coin.id)
    )
    new_count = len(inserted.all())
    await db.execute(insert(LatestQuote).values(quote_rows).on_conflict_do_nothing(index_elements=["coin_id"]))
    await db.commit()
    return new_count
