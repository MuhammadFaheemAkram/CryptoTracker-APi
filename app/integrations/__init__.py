"""
The outside world's APIs (Phase 3), each behind a small client:

    http.py        one way to build an HTTP client (User-Agent, timeouts)
    rate_limit.py  a token bucket in Redis, shared by every process
    coingecko.py   the catalogue and polled prices
    coinbase.py    Coinbase's product list and one product's ticker (REST)

The WebSocket feed itself is a MarketFeed: app/market/coinbase_feed.py.

Android analogy: the Retrofit interfaces of an app's data layer. Nothing
outside these files knows a URL, a header or an upstream's error format.
"""
