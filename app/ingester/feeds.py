"""
Which feed does the leader run? (settings.market_feed)

    simulated   the apps' random walk (Phase 2)
    live        real prices (Phase 3):
                  CoinbaseFeed  for every coin with an enabled Coinbase source
                  PollingFeed   CoinGecko, for every coin with a CoinGecko
                                source (all of them: the fallback), or every
                                coin when coin_sources is still empty
                as ONE stream (CombinedFeed)

A feed is built FRESH every time a process starts leading, and again when
the catalogue's coins or sources change (the leader checks every minute,
app/ingester/engine.py): a new leader continues the market from where the
old one left it, and a new mapping goes live without a restart.

The HTTP clients (CoinGecko, Coinbase REST) live as long as the PROCESS
(LiveClients, opened by app/ingester/__main__.py): feeds come and go, the
connection pools stay.
"""

import random
from collections.abc import Callable
from dataclasses import dataclass

import httpx

from app.core.config import settings
from app.ingester.quote_store import CatalogueCoin
from app.integrations.coinbase import fetch_ticker
from app.integrations.coingecko import CoinGeckoClient
from app.integrations.http import make_http_client, tls_context
from app.market.coinbase_feed import CoinbaseFeed
from app.market.combined_feed import CombinedFeed
from app.market.freshness import SOURCE_COINGECKO
from app.market.polling_feed import PollingFeed
from app.market.simulated_feed import SimulatedFeed, simulated_coin
from app.market.sources import VENUE_COINBASE, VENUE_COINGECKO
from app.market.state import MarketState
from app.market.ticks import MarketFeed

FeedFactory = Callable[[list[CatalogueCoin], MarketState], MarketFeed]


@dataclass
class LiveClients:
    coingecko: CoinGeckoClient
    coinbase_http: httpx.AsyncClient

    async def aclose(self) -> None:
        await self.coingecko.http.aclose()
        await self.coinbase_http.aclose()


def open_live_clients(redis, coingecko_transport=None, coinbase_transport=None) -> LiveClients:
    from app.worker import make_coingecko_client  # the one way to build it (shared budget)

    return LiveClients(
        coingecko=make_coingecko_client(redis, transport=coingecko_transport),
        coinbase_http=make_http_client(settings.coinbase_rest_url, transport=coinbase_transport),
    )


def build_simulated_feed(catalogue: list[CatalogueCoin], state: MarketState, step_seconds: float, seed: int | None) -> SimulatedFeed:
    coins = []
    for entry in catalogue:
        quote = state.quotes.get(entry.coin_id)
        price = None
        change = 0.0
        if quote is not None:
            price = quote.price
            change = quote.change_24h_pct
        coin = simulated_coin(entry.coin_id, entry.sparkline_7d, price, change)
        if coin is not None:
            coins.append(coin)
    return SimulatedFeed(coins, step_seconds=step_seconds, rng=random.Random(seed))


def primary_sources(catalogue: list[CatalogueCoin]) -> dict[str, str]:
    """
    For the live market: coin -> its primary source (the enabled source with
    the lowest priority). A coin with no source rows yet is CoinGecko's.
    """
    result = {}
    for coin in catalogue:
        if len(coin.sources) > 0:
            result[coin.coin_id] = coin.sources[0].venue
        else:
            result[coin.coin_id] = SOURCE_COINGECKO
    return result


def build_live_feed(catalogue: list[CatalogueCoin], live: LiveClients) -> MarketFeed:
    products = {}
    polled = []
    for coin in catalogue:
        if len(coin.sources) == 0:
            polled.append(coin.coin_id)  # nothing mapped yet: CoinGecko knows every id
            continue
        for source in coin.sources:
            if source.venue == VENUE_COINBASE:
                products[source.product_id] = coin.coin_id
            elif source.venue == VENUE_COINGECKO:
                polled.append(coin.coin_id)

    feeds: list[MarketFeed] = []
    if len(products) > 0:
        url = settings.coinbase_ws_url
        ssl_context = None
        if url.startswith("wss://"):
            ssl_context = tls_context()

        async def missed_trade(product_id: str) -> dict:
            return await fetch_ticker(live.coinbase_http, product_id)

        feeds.append(
            CoinbaseFeed(
                products,
                url,
                silence_seconds=settings.coinbase_silence_seconds,
                reconnect_min_seconds=settings.reconnect_min_seconds,
                reconnect_max_seconds=settings.reconnect_max_seconds,
                fetch_ticker=missed_trade,
                ssl_context=ssl_context,
            )
        )
    if len(polled) > 0:
        feeds.append(PollingFeed(polled, live.coingecko.simple_prices, settings.poll_interval_seconds))
    return CombinedFeed(feeds)


def make_feed_factory(live: LiveClients | None) -> FeedFactory:
    def factory(catalogue: list[CatalogueCoin], state: MarketState) -> MarketFeed:
        if settings.market_feed == "simulated":
            return build_simulated_feed(catalogue, state, settings.sim_step_ms / 1000, settings.sim_seed)
        if live is None:
            raise RuntimeError("the live market needs LiveClients")
        return build_live_feed(catalogue, live)

    return factory


def build_feed(catalogue: list[CatalogueCoin], state: MarketState) -> MarketFeed:
    """The simulated market (Phase 2's factory; the tests use it)."""
    return build_simulated_feed(catalogue, state, settings.sim_step_ms / 1000, settings.sim_seed)


def primary_sources_for_settings(catalogue: list[CatalogueCoin]) -> dict[str, str]:
    """The simulated market has one source: no primary/fallback rules ({})."""
    if settings.market_feed == "simulated":
        return {}
    return primary_sources(catalogue)
