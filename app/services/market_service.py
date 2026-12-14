"""
MarketService: the public market, for one request.

    GET /v1/market/coins        every listed coin with its latest price, by rank
    GET /v1/market/coins/{id}   one coin (listed or not: a delisted coin you
                                hold must still show its name)
    GET /v1/market/quotes       the live snapshot: prices only, with its seq

Phase 1 ran one SELECT per request here. From Phase 2 the work lives in the
process-wide MarketView (app/services/market_view.py): the catalogue from
PostgreSQL every few seconds, the prices from the ingester's Redis snapshot,
each finished document built once per market batch. This class is the thin
per-request door to it (it holds the request's database session, which the
view only uses when the catalogue is due for a reload).

THE ORDER (unchanged from Phase 1, now in MarketView._load_catalogue):
    ORDER BY coins.rank ASC NULLS LAST, coins.id
NULLS LAST: a coin with no rank goes to the bottom, not the top. `coins.id`
as the tie-breaker: two coins sharing a rank mid-refresh must not swap
places between two requests (and change the ETag for nothing).
"""

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import NotFoundError
from app.services.market_view import Document, MarketView, market_view


class MarketService:
    def __init__(self, db: AsyncSession, view: MarketView = market_view):
        self.db = db
        self.view = view

    async def coins(self) -> Document:
        return await self.view.coins_document(self.db)

    async def quotes(self) -> Document:
        return await self.view.quotes_document(self.db)

    async def coin(self, coin_id: str) -> dict:
        body = await self.view.coin(self.db, coin_id)
        if body is None:
            raise NotFoundError(f"No coin with the id '{coin_id}'.")
        return body
