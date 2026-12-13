"""
The public market (under /v1, NO login):

    GET /v1/market/coins        every listed coin + its latest price, by rank
    GET /v1/market/coins/{id}   one coin

Both answer with:
    ETag: "mk-<hash of the body>"          a 304 when If-None-Match matches
    Cache-Control: public, max-age=5       anyone (a CDN, nginx) may keep it 5 s

PUBLIC vs PRIVATE CACHING
Everything under /v1/me is `private, no-store` (one person's data). The
market is the opposite: the same bytes for every phone in the world, so a
shared cache in front of the API may answer thousands of phones from one
copy. That is the single biggest lever for a read-heavy public endpoint, and
Phase 8 measures it.

WHY NOT LONGER THAN 5 s? From Phase 2 these prices move every second. The
list is what a phone shows BEFORE its live stream (Phase 4) connects, so it
should be close to live. (settings.market_cache_seconds)

Android: OkHttp's Cache and iOS's URLCache honour both headers by themselves.
"""

from typing import Annotated

from fastapi import APIRouter, Path, Request
from fastapi.responses import JSONResponse, Response

from app.api.deps import MarketServiceDep
from app.api.openapi_errors import errors
from app.core.config import settings
from app.core.http_cache import content_etag, if_none_match_matches, not_modified
from app.schemas import MarketCoinResponse, MarketCoinsResponse

router = APIRouter(prefix="/market", tags=["Market"])

ETAG_PREFIX = "mk"

CoinId = Annotated[str, Path(min_length=1, max_length=64, description="A coin id, e.g. `bitcoin`.", examples=["bitcoin"])]


def cacheable_json(request: Request, body: dict) -> Response:
    """
    The body as JSON with a content ETag, or a 304 when the phone already has it.
    Both carry the same Cache-Control (a 304 refreshes the cached copy's age).
    """
    etag = content_etag(ETAG_PREFIX, body)
    headers = {
        "ETag": etag,
        "Cache-Control": f"public, max-age={settings.market_cache_seconds}",
    }
    if if_none_match_matches(request, etag):
        return not_modified(headers)
    return JSONResponse(content=body, headers=headers)


@router.get("/coins", response_model=MarketCoinsResponse, responses={304: {"description": "Your copy is current (If-None-Match)."}})
async def list_coins(request: Request, service: MarketServiceDep):
    """
    Every listed coin, ordered by market-cap rank, each with its latest price
    (`quote`, null if it has none yet). Money is **text** (`"67240.5"`), percentages
    and sparkline points are numbers. See docs/API_CONTRACT.md.
    """
    market = await service.list_coins()
    return cacheable_json(request, market.model_dump(mode="json", by_alias=True))


@router.get(
    "/coins/{coin_id}",
    response_model=MarketCoinResponse,
    responses={304: {"description": "Your copy is current (If-None-Match)."}, **errors(404)},
)
async def get_coin(coin_id: CoinId, request: Request, service: MarketServiceDep):
    """One coin by id, listed or not (a coin you hold must still have a name). **404** `NOT_FOUND`."""
    market_coin = await service.get_coin(coin_id)
    return cacheable_json(request, market_coin.model_dump(mode="json", by_alias=True))
