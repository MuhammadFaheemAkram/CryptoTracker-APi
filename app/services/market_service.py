"""
MarketService: the public market, read from PostgreSQL.

    GET /v1/market/coins        every listed coin with its latest price, by rank
    GET /v1/market/coins/{id}   one coin (listed or not: a delisted coin you
                                hold must still show its name)

ONE STATEMENT PER REQUEST
    SELECT coins.*, quotes_latest.*
    FROM coins LEFT OUTER JOIN quotes_latest ON quotes_latest.coin_id = coins.id
    WHERE coins.is_listed
    ORDER BY coins.rank ASC NULLS LAST, coins.id

LEFT OUTER JOIN, not JOIN: a coin with no price yet must still be listed
(with "quote": null), not silently disappear. NULLS LAST: a coin with no rank
goes to the bottom, not the top (PostgreSQL sorts NULL as the LARGEST value,
so ASC already puts it last; saying it makes it impossible to miss).
`coins.id` as the tie-breaker: two coins sharing a rank mid-refresh must not
swap places between two requests (and change the ETag for nothing).

From Phase 2 the prices come from the ingester's snapshot instead of
quotes_latest, and this list is built once per change and kept in memory
(FlagKit's snapshot lesson). Phase 1 keeps it plain.
"""

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import NotFoundError
from app.models import Coin, LatestQuote
from app.schemas import CoinResponse, MarketCoinResponse, MarketCoinsResponse, QuoteResponse

# Every price in Phase 1 is in US dollars (the seed's, and later the
# exchange's). Phase 6 adds real conversion with FX rates.
MARKET_CURRENCY = "USD"


def coin_response(coin: Coin, quote: LatestQuote | None) -> CoinResponse:
    """One row pair -> the wire shape (the quote's columns renamed for the phone)."""
    quote_response = None
    if quote is not None:
        quote_response = QuoteResponse(
            price=quote.price,
            change_24h_pct=quote.change_24h_pct,
            source=quote.source,
            updated_at=quote.quoted_at,
        )
    return CoinResponse(
        id=coin.id,
        symbol=coin.symbol,
        name=coin.name,
        rank=coin.rank,
        market_cap=coin.market_cap,
        volume_24h=coin.volume_24h,
        circulating_supply=coin.circulating_supply,
        total_supply=coin.total_supply,
        all_time_high=coin.all_time_high,
        sparkline_7d=coin.sparkline_7d,
        quote=quote_response,
    )


class MarketService:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def list_coins(self) -> MarketCoinsResponse:
        statement = (
            select(Coin, LatestQuote)
            .outerjoin(LatestQuote, LatestQuote.coin_id == Coin.id)
            .where(Coin.is_listed.is_(True))
            .order_by(Coin.rank.asc().nulls_last(), Coin.id)
        )
        rows = await self.db.execute(statement)
        coins = []
        for coin, quote in rows:
            coins.append(coin_response(coin, quote))
        return MarketCoinsResponse(currency=MARKET_CURRENCY, coins=coins)

    async def get_coin(self, coin_id: str) -> MarketCoinResponse:
        statement = (
            select(Coin, LatestQuote)
            .outerjoin(LatestQuote, LatestQuote.coin_id == Coin.id)
            .where(Coin.id == coin_id)
        )
        row = (await self.db.execute(statement)).first()
        if row is None:
            raise NotFoundError(f"No coin with the id '{coin_id}'.")
        coin, quote = row
        return MarketCoinResponse(currency=MARKET_CURRENCY, coin=coin_response(coin, quote))
