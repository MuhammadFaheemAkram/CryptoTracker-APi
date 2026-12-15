"""
COINBASE EXCHANGE, REST (Phase 3). Public market data: no account, no key.

    products()          GET /products               every trading pair, with
                                                    its status
    ticker(product_id)  GET /products/{id}/ticker   the LAST trade of one pair

    candles(product_id, granularity, start, end)
                        GET /products/{id}/candles  the exchange's OWN candles
                                                    (Phase 5), at most 300 a call

products() feeds the worker's source mapping (app/services/sources_refresh.py).
ticker() is how the live feed recovers a trade it missed
(app/market/coinbase_feed.py, "gaps").

A product as Coinbase lists it (the fields we use):
    {"id": "BTC-USD", "base_currency": "BTC", "quote_currency": "USD",
     "status": "online", "trading_disabled": false, "cancel_only": false}
status is "online" or "delisted" (the docs also name "offline" and
"internal"); DAI-USD, MATIC-USD and RNDR-USD are "delisted" today.

CANDLES ARRIVE AS JSON NUMBERS (unlike the ticker's text prices):
[1765843200, 89012.01, 89100.5, ...]. Parsed with parse_float=Decimal, as
CoinGecko's (Phase 3): never through a binary float.

THE LIMIT is ~10 public requests a second per IP. The worker's backfill
could go far faster, so its calls take a token from a bucket shared through
Redis (app/integrations/rate_limit.py), and a 429 blocks every process for
a while.
"""

import asyncio
import json
from datetime import datetime, timedelta
from decimal import Decimal

import httpx

from app.integrations.rate_limit import SharedBucket
from app.market.candles import ExchangeCandle, parse_coinbase_candles

# Coinbase's maximum per request.
CANDLES_PER_CALL = 300
# Coinbase's granularities we use (seconds): minutes, hours, days.
GRANULARITY = {"1m": 60, "1h": 3600, "1d": 86_400}
# After a 429 without Retry-After.
DEFAULT_BLOCK_SECONDS = 10.0


class CoinbaseError(Exception):
    pass


async def _get_json(http: httpx.AsyncClient, path: str) -> object:
    try:
        response = await http.get(path)
    except httpx.HTTPError as error:
        raise CoinbaseError(f"{path}: {type(error).__name__}") from error
    if response.status_code >= 400:
        raise CoinbaseError(f"{path}: HTTP {response.status_code}")
    try:
        return response.json()
    except ValueError as error:
        raise CoinbaseError(f"{path}: not JSON") from error


async def fetch_products(http: httpx.AsyncClient) -> list[dict]:
    body = await _get_json(http, "/products")
    if not isinstance(body, list):
        raise CoinbaseError("/products: not a list")
    return body


class CoinbaseCandles:
    """The worker's client for Coinbase's REST candles, with the shared budget."""

    def __init__(self, http: httpx.AsyncClient, bucket: SharedBucket, max_wait_seconds: float = 5.0):
        self.http = http
        self.bucket = bucket
        self.max_wait_seconds = max_wait_seconds
        self.calls = 0
        self.skipped_rows = 0

    async def candles(self, product_id: str, resolution: str, start: datetime, end: datetime) -> list[ExchangeCandle]:
        """
        The exchange's closed candles with start <= bucket_start < end (at
        most CANDLES_PER_CALL buckets: the caller pages). Oldest first.
        Raises CoinbaseError.
        """
        granularity = GRANULARITY[resolution]
        step = timedelta(seconds=granularity)
        if (end - start) / step > CANDLES_PER_CALL:
            raise ValueError("more than one page of candles")
        wait = await self.bucket.take()
        if wait > self.max_wait_seconds:
            raise CoinbaseError(f"our Coinbase budget is spent (retry in {wait:.0f} s)")
        if wait > 0:
            await asyncio.sleep(wait)
        path = f"/products/{product_id}/candles"
        # Coinbase's `end` is inclusive: ask up to the last bucket we want.
        params = {"granularity": str(granularity), "start": start.isoformat(), "end": (end - step).isoformat()}
        self.calls = self.calls + 1
        try:
            response = await self.http.get(path, params=params)
        except httpx.HTTPError as error:
            raise CoinbaseError(f"{path}: {type(error).__name__}") from error
        if response.status_code == 429:
            await self.bucket.block(DEFAULT_BLOCK_SECONDS)
            raise CoinbaseError(f"{path}: HTTP 429 (blocked {DEFAULT_BLOCK_SECONDS:.0f} s)")
        if response.status_code >= 400:
            raise CoinbaseError(f"{path}: HTTP {response.status_code}")
        try:
            body = json.loads(response.content, parse_float=Decimal)
        except ValueError as error:
            raise CoinbaseError(f"{path}: not JSON") from error
        if not isinstance(body, list):
            raise CoinbaseError(f"{path}: not a list")
        candles, skipped = parse_coinbase_candles(body)
        self.skipped_rows = self.skipped_rows + skipped
        inside = []
        for candle in candles:
            if start <= candle.bucket_start < end:
                inside.append(candle)
        return inside


async def fetch_ticker(http: httpx.AsyncClient, product_id: str) -> dict:
    """{"trade_id": 863446398, "price": "1441.77", "time": "2026-12-14T17:53:01.014462Z", ...}"""
    body = await _get_json(http, f"/products/{product_id}/ticker")
    if not isinstance(body, dict):
        raise CoinbaseError(f"/products/{product_id}/ticker: not an object")
    return body
