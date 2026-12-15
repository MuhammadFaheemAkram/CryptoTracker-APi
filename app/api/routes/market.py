"""
The public market (under /v1, NO login):

    GET /v1/market/coins        every listed coin + its latest price, by rank
    GET /v1/market/coins/{id}   one coin
    GET /v1/market/quotes       the live snapshot: prices only, with its seq (Phase 2)
    GET /v1/market/coins/{id}/chart?range=LIVE|1D|7D|1M|1Y|ALL   history (Phase 5)

All three answer with:
    ETag: "<mk|mq>-<hash of the body>"      a 304 when If-None-Match matches
    Cache-Control: public, max-age=N       anyone (a CDN, nginx) may keep it N s

PUBLIC vs PRIVATE CACHING
Everything under /v1/me is `private, no-store` (one person's data). The
market is the opposite: the same bytes for every phone in the world, so a
shared cache in front of the API may answer thousands of phones from one
copy. That is the single biggest lever for a read-heavy public endpoint, and
Phase 8 measures it.

WHY SO SHORT? From Phase 2 these prices move every second. The coin list is
what a phone shows BEFORE its live stream (Phase 4) connects: 5 s
(settings.market_cache_seconds). The quotes snapshot IS the live market:
1 s (settings.market_quotes_cache_seconds).

THE BYTES ARE READY-MADE: the list and the quotes are built (and gzipped)
once per market batch by MarketView (app/services/market_view.py) and sent
as they are, so a 200 and a 304 cost the same: one Redis GET. A phone that
sends Accept-Encoding: gzip (OkHttp and URLSession do, by themselves) gets
the gzip bytes and the ETag "mk-…-gzip".

Android: OkHttp's Cache and iOS's URLCache honour both headers by themselves.
"""

from typing import Annotated, Literal

from fastapi import APIRouter, Path, Query, Request
from fastapi.responses import JSONResponse, Response

from app.api.deps import ChartServiceDep, MarketServiceDep
from app.core import clock
from app.api.openapi_errors import errors
from app.core.config import settings
from app.core.http_cache import accepts_gzip, content_etag, if_none_match_matches, not_modified
from app.schemas import MarketChartResponse, MarketCoinResponse, MarketCoinsResponse, MarketQuotesResponse
from app.services.market_view import Document

router = APIRouter(prefix="/market", tags=["Market"])

ETAG_PREFIX = "mk"

CoinId = Annotated[str, Path(min_length=1, max_length=64, description="A coin id, e.g. `bitcoin`.", examples=["bitcoin"])]


def cache_headers(etag: str, max_age: int) -> dict[str, str]:
    return {"ETag": etag, "Cache-Control": f"public, max-age={max_age}"}


def ready_made(request: Request, document: Document, max_age: int) -> Response:
    """
    Prepared bytes, gzipped when the phone takes gzip (and it's smaller), or a
    304 when the phone already has either representation. Every answer says
    `Vary: Accept-Encoding`, so a shared cache keeps the two apart.
    """
    use_gzip = accepts_gzip(request) and len(document.gzip_body) < len(document.body)
    etag = document.gzip_etag if use_gzip else document.etag
    headers = cache_headers(etag, max_age)
    headers["Vary"] = "Accept-Encoding"
    if if_none_match_matches(request, document.etag, document.gzip_etag):
        return not_modified(headers)
    if use_gzip:
        headers["Content-Encoding"] = "gzip"
        return Response(content=document.gzip_body, media_type="application/json", headers=headers)
    return Response(content=document.body, media_type="application/json", headers=headers)


def cacheable_json(request: Request, body: dict) -> Response:
    """A small body built per request, with a content ETag, or a 304."""
    etag = content_etag(ETAG_PREFIX, body)
    headers = cache_headers(etag, settings.market_cache_seconds)
    if if_none_match_matches(request, etag):
        return not_modified(headers)
    return JSONResponse(content=body, headers=headers)


NOT_MODIFIED = {304: {"description": "Your copy is current (If-None-Match)."}}


@router.get("/coins", response_model=MarketCoinsResponse, responses=NOT_MODIFIED)
async def list_coins(request: Request, service: MarketServiceDep):
    """
    Every listed coin, ordered by market-cap rank, each with its latest price
    (`quote`, null if it has none yet). Money is **text** (`"67240.5"`), percentages
    and sparkline points are numbers. See docs/API_CONTRACT.md.
    """
    document = await service.coins()
    return ready_made(request, document, settings.market_cache_seconds)


@router.get("/quotes", response_model=MarketQuotesResponse, responses=NOT_MODIFIED)
async def market_quotes(request: Request, service: MarketServiceDep):
    """
    The live market, prices only: every listed coin's latest quote, by rank, and
    `seq`, the number of the latest market batch included. Cheaper than the coin
    list when a phone already has the catalogue.
    """
    document = await service.quotes()
    return ready_made(request, document, settings.market_quotes_cache_seconds)


@router.get("/coins/{coin_id}", response_model=MarketCoinResponse, responses={**NOT_MODIFIED, **errors(404)})
async def get_coin(coin_id: CoinId, request: Request, service: MarketServiceDep):
    """One coin by id, listed or not (a coin you hold must still have a name). **404** `NOT_FOUND`."""
    body = await service.coin(coin_id)
    return cacheable_json(request, body)


ChartRangeName = Literal["LIVE", "1D", "7D", "1M", "1Y", "ALL"]


@router.get("/coins/{coin_id}/chart", response_model=MarketChartResponse, responses={**NOT_MODIFIED, **errors(404)})
async def coin_chart(
    coin_id: CoinId,
    request: Request,
    service: ChartServiceDep,
    chart_range: Annotated[ChartRangeName, Query(alias="range", description="LIVE (last hour of minutes), 1D, 7D, 1M, 1Y or ALL.")] = "1D",
):
    """
    A coin's price history for one range (Phase 5): closed buckets only, at
    most 366 points, oldest first. `nextUpdateAt` says when the next bucket
    appears. Delisted coins keep their history. **404** `NOT_FOUND`.

    Cached until the next bucket closes; `Cache-Control: max-age` is at most
    60 s (then the phone revalidates with its ETag and usually gets a 304).
    """
    document, next_update_at = await service.chart(coin_id, chart_range)
    seconds_left = int((next_update_at - clock.utc_now()).total_seconds())
    max_age = max(0, min(settings.chart_max_age_seconds, seconds_left))
    return ready_made(request, document, max_age)
