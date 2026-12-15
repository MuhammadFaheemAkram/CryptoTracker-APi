"""
COINGECKO (Phase 3): the catalogue, and prices for coins no exchange gives us.

    markets(ids)        GET /coins/markets   names, symbols, ranks, market cap,
                                             volume, supply, ATH, 7-day sparkline
    simple_prices(ids)  GET /simple/price    price + 24 h change + when, for many
                                             coins in ONE call
    market_chart(id, days)                   prices over time (Phase 5): every
                        GET /coins/{id}/market_chart   ~5 min for 1 day, hourly up to
                                             90 days, daily beyond (365 days at
                                             most without a paid plan)

THE NUMBERS ARRIVE AS JSON FLOATS
CoinGecko sends `"current_price": 3.210821887336593e-06`. json.loads would
turn that into a binary float before we ever see it, so the body is parsed
with parse_float=Decimal: every number becomes the exact Decimal of the
digits in the text, and nothing passes through float at all.

ERRORS
    429 Too Many Requests   -> RateLimited(retry_after): every process backs
                               off (SharedBucket.block); Retry-After when the
                               answer has one, else 60 s
    our own budget is spent -> RateLimited too, without calling at all
    other 4xx / 5xx / network -> CoinGeckoError
The callers keep their last good data: the catalogue keeps yesterday's
market caps, the poller keeps the last prices (which go stale, visibly).

The key (optional) goes in a HEADER, never in the URL: URLs end up in logs.
"""

import json
import logging
from datetime import UTC, datetime
from decimal import Decimal
from email.utils import parsedate_to_datetime

import httpx

from app.integrations.rate_limit import SharedBucket

logger = logging.getLogger(__name__)

# The documented maximums per request.
MARKETS_PAGE_SIZE = 250
SIMPLE_PRICE_IDS_PER_CALL = 500
DEFAULT_RETRY_AFTER_SECONDS = 60.0


class CoinGeckoError(Exception):
    """The call failed (network, 4xx, 5xx, a body we can't read)."""


class RateLimited(CoinGeckoError):
    def __init__(self, retry_after: float, reason: str):
        super().__init__(f"{reason}: retry in {retry_after:.0f} s")
        self.retry_after = retry_after


def retry_after_seconds(header: str | None, now: datetime) -> float:
    """Retry-After is either seconds ("30") or an HTTP date. Missing or odd -> 60 s."""
    if header is None:
        return DEFAULT_RETRY_AFTER_SECONDS
    text = header.strip()
    if text.isdigit():
        return float(text)
    try:
        moment = parsedate_to_datetime(text)
    except (TypeError, ValueError):
        return DEFAULT_RETRY_AFTER_SECONDS
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)
    return max(0.0, (moment - now).total_seconds())


def chunks(items: list[str], size: int) -> list[list[str]]:
    result = []
    for start in range(0, len(items), size):
        result.append(items[start:start + size])
    return result


class CoinGeckoClient:
    def __init__(self, http: httpx.AsyncClient, bucket: SharedBucket, api_key: str | None = None):
        self.http = http
        self.bucket = bucket
        self.headers = {}
        if api_key:
            self.headers["x-cg-demo-api-key"] = api_key
        self.calls = 0  # for logs and the measurements

    async def _get(self, path: str, params: dict[str, str]) -> object:
        wait = await self.bucket.take()
        if wait > 0:
            raise RateLimited(wait, "our CoinGecko budget is spent")
        self.calls = self.calls + 1
        try:
            response = await self.http.get(path, params=params, headers=self.headers)
        except httpx.HTTPError as error:
            raise CoinGeckoError(f"{path}: {type(error).__name__}") from error
        if response.status_code == 429:
            retry_after = retry_after_seconds(response.headers.get("retry-after"), datetime.now(UTC))
            await self.bucket.block(retry_after)
            raise RateLimited(retry_after, "CoinGecko said 429")
        if response.status_code >= 400:
            # The body says why (an invalid key: error code 10002 / 10010 /
            # 10011), but it's logged by the caller from this message only:
            # never the request's headers.
            raise CoinGeckoError(f"{path}: HTTP {response.status_code} {response.text[:200]}")
        try:
            return json.loads(response.content, parse_float=Decimal)
        except ValueError as error:
            raise CoinGeckoError(f"{path}: not JSON") from error

    async def markets(self, ids: list[str]) -> list[dict]:
        """Every coin in `ids` that CoinGecko knows (an unknown id is simply absent)."""
        result = []
        for group in chunks(ids, MARKETS_PAGE_SIZE):
            params = {
                "vs_currency": "usd",
                "ids": ",".join(group),
                "per_page": str(MARKETS_PAGE_SIZE),
                "page": "1",
                "sparkline": "true",
                "precision": "full",
            }
            body = await self._get("/coins/markets", params)
            if not isinstance(body, list):
                raise CoinGeckoError("/coins/markets: not a list")
            result.extend(body)
        return result

    async def market_chart(self, coin_id: str, days: int) -> list:
        """[[unix ms, price], ...] for the last `days` days (CoinGecko picks the spacing)."""
        params = {"vs_currency": "usd", "days": str(days), "precision": "full"}
        body = await self._get(f"/coins/{coin_id}/market_chart", params)
        if not isinstance(body, dict) or not isinstance(body.get("prices"), list):
            raise CoinGeckoError(f"/coins/{coin_id}/market_chart: no prices")
        return body["prices"]

    async def simple_prices(self, ids: list[str]) -> dict[str, dict]:
        """{coin id: {"usd": price, "usd_24h_change": pct, "last_updated_at": unix seconds}}"""
        result = {}
        for group in chunks(ids, SIMPLE_PRICE_IDS_PER_CALL):
            params = {
                "ids": ",".join(group),
                "vs_currencies": "usd",
                "include_24hr_change": "true",
                "include_last_updated_at": "true",
                "precision": "full",
            }
            body = await self._get("/simple/price", params)
            if not isinstance(body, dict):
                raise CoinGeckoError("/simple/price: not an object")
            result.update(body)
        return result
