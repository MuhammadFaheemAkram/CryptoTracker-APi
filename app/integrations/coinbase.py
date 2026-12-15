"""
COINBASE EXCHANGE, REST (Phase 3). Public market data: no account, no key.

    products()          GET /products               every trading pair, with
                                                    its status
    ticker(product_id)  GET /products/{id}/ticker   the LAST trade of one pair

products() feeds the worker's source mapping (app/services/sources_refresh.py).
ticker() is how the live feed recovers a trade it missed
(app/market/coinbase_feed.py, "gaps").

A product as Coinbase lists it (the fields we use):
    {"id": "BTC-USD", "base_currency": "BTC", "quote_currency": "USD",
     "status": "online", "trading_disabled": false, "cancel_only": false}
status is "online" or "delisted" (the docs also name "offline" and
"internal"); DAI-USD, MATIC-USD and RNDR-USD are "delisted" today.
"""

import httpx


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


async def fetch_ticker(http: httpx.AsyncClient, product_id: str) -> dict:
    """{"trade_id": 863446398, "price": "1441.77", "time": "2026-12-14T17:53:01.014462Z", ...}"""
    body = await _get_json(http, f"/products/{product_id}/ticker")
    if not isinstance(body, dict):
        raise CoinbaseError(f"/products/{product_id}/ticker: not an object")
    return body
