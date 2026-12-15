"""
THE ONE TEST THAT TOUCHES THE INTERNET, and only when asked:

    LIVE_TESTS=1 .venv/bin/pytest tests/test_live_upstreams.py

It checks what no fake can: that Coinbase and CoinGecko still speak the
format our code expects (fields renamed, an endpoint moved, TLS changes).
Skipped otherwise, so the suite never depends on the network.
"""

import asyncio
import os
from decimal import Decimal

import pytest

from app.integrations.coinbase import fetch_products
from app.integrations.http import make_http_client, tls_context
from app.market.coinbase_feed import CoinbaseFeed
from app.market.polling_feed import tick_from_simple_price
from app.worker import make_coingecko_client

pytestmark = pytest.mark.skipif(os.environ.get("LIVE_TESTS") != "1", reason="set LIVE_TESTS=1 to call the real Coinbase and CoinGecko")


async def test_coinbase_streams_real_trades_and_heartbeats():
    feed = CoinbaseFeed({"BTC-USD": "bitcoin", "ETH-USD": "ethereum"}, "wss://ws-feed.exchange.coinbase.com", ssl_context=tls_context())
    ticks = []
    stream = feed.ticks()
    async with asyncio.timeout(15):
        async for tick in stream:
            ticks.append(tick)
            if len(ticks) >= 6:
                break
    await stream.aclose()
    assert feed.refused == set()
    assert {tick.coin_id for tick in ticks} == {"bitcoin", "ethereum"}
    assert all(isinstance(tick.price, Decimal) and tick.price > 0 for tick in ticks)
    assert any(tick.open_24h is not None for tick in ticks)


async def test_coinbase_lists_btc_usd_as_online():
    async with make_http_client("https://api.exchange.coinbase.com") as http:
        products = await fetch_products(http)
    btc = [p for p in products if p["id"] == "BTC-USD"][0]
    assert (btc["status"], btc["trading_disabled"]) == ("online", False)


async def test_coingecko_prices_parse_into_ticks(redis):
    client = make_coingecko_client(redis)
    try:
        prices = await client.simple_prices(["bitcoin", "shiba-inu"])
        markets = await client.markets(["bitcoin"])
    finally:
        await client.http.aclose()
    for coin_id in ["bitcoin", "shiba-inu"]:
        tick = tick_from_simple_price(coin_id, prices[coin_id])
        assert tick is not None and tick.price > 0 and tick.open_24h is not None
    assert markets[0]["id"] == "bitcoin" and len(markets[0]["sparkline_in_7d"]["price"]) > 100
