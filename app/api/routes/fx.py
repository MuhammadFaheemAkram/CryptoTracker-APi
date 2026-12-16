"""
FX rates (Phase 6A, public: no login, cacheable).

    GET /v1/fx                 the newest rates
    GET /v1/fx?date=2025-03-09 the rates in force that day (a Sunday: Friday's)

    {"base": "USD", "date": "2026-12-15", "source": "...", "stale": false,
     "rates": {"USD": "1", "EUR": "0.93171", "GBP": "0.7797", "JPY": "162.04"}}

THE APPS: price × rate, then format with the currency's symbol. Before this,
both apps put a € sign on the USD number ("reformatted, never re-rated").

CACHING: the newest rates change at most once a business day, so phones
and proxies may keep them an hour (ETag, then 304). A date more than a week
back never changes: a day.
"""

from datetime import timedelta
from typing import Annotated

from fastapi import APIRouter, Query, Request
from fastapi.responses import JSONResponse

from app.api.deps import DbSession
from app.core import clock
from app.core.exceptions import BusinessRuleError
from app.core.http_cache import content_etag, if_none_match_matches, not_modified
from app.schemas import FxRatesResponse
from app.schemas.common import IsoDay
from app.services.fx import BASE_CURRENCY, rates_on

router = APIRouter(prefix="/fx", tags=["FX"])

SOURCE = "European Central Bank reference rates, via Frankfurter"
LATEST_MAX_AGE = 3600
PAST_MAX_AGE = 86400
NOT_MODIFIED = {304: {"description": "Your copy is current (If-None-Match)."}}


@router.get("", response_model=FxRatesResponse, responses=NOT_MODIFIED)
async def fx_rates(
    request: Request,
    db: DbSession,
    # IsoDay, not `date`: lax Pydantic read ?date=0 as 1 January 1970 (Phase 8B).
    on: Annotated[IsoDay | None, Query(alias="date", description="A day (YYYY-MM-DD); default: the newest rates.")] = None,
):
    today = clock.utc_now().date()
    if on is not None and on > today:
        raise BusinessRuleError("No rates for a future date.")
    day = on if on is not None else today
    found = await rates_on(db, day)
    rates = {}
    for currency in sorted(found.rates):
        rates[currency] = found.rates[currency]
    # Staleness only means something for "the newest": a past date's rates are what they were.
    stale = found.day is None or (on is None and found.is_stale(today)) or (on is not None and found.is_stale(on))
    body = FxRatesResponse(base=BASE_CURRENCY, date=found.day, rates=rates, stale=stale, source=SOURCE)
    content = body.model_dump(mode="json", by_alias=True)
    max_age = LATEST_MAX_AGE
    if on is not None and on < today - timedelta(days=7):
        max_age = PAST_MAX_AGE
    etag = content_etag("fx", content)
    headers = {"ETag": etag, "Cache-Control": f"public, max-age={max_age}"}
    if if_none_match_matches(request, etag):
        return not_modified(headers)
    return JSONResponse(content=content, headers=headers)
