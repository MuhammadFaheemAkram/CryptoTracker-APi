"""
COINGECKO'S PRICES, ASKED EVERY 60 s (Phase 3): a MarketFeed for coins no
exchange gives us live, and everyone's fallback.

    every poll_interval_seconds:
        GET /simple/price?ids=<EVERY followed coin>&include_24hr_change&include_last_updated_at
        -> one Tick per coin: source "coingecko", the time CoinGecko last
           updated it, the 24 h open derived from its 24 h change

ONE CALL FOR EVERY COIN, NOT ONLY THE UNLISTED ONES
Asking for 32 coins costs the same single call as asking for 6 (USDC, TRX,
LEO, DAI, MATIC, Render-before-its-rename). The extra ticks are FALLBACKS:
the market state ignores them while Coinbase's price is fresh and uses them
the moment it isn't (app/market/state.py). So a Coinbase outage costs us
nothing extra and loses no coin.

THE TIME IS COINGECKO'S
A tick's exchange_time is `last_updated_at`, when CoinGecko last computed
that price (typically 5-20 s before we ask), never the time we asked. A coin
CoinGecko stopped updating (MATIC since February 2026) keeps its old time,
so it shows as stale instead of looking live.

THE PRICE IS ROUNDED TO 8 SIGNIFICANT DIGITS
CoinGecko sends floats ("46683.95146672096"); its last digits are float
noise, not cents anybody paid (app/domain/money.py, round_significant).

FAILURES: a failed call (network, 5xx, 429, our own budget spent) is logged
once per outage and the round is skipped; the next round tries again. The
prices we have meanwhile simply grow old, and visibly stale.
"""

import asyncio
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime
from decimal import Decimal

from app.domain.money import MONEY_CONTEXT, round_significant, upstream_amount
from app.integrations.coingecko import CoinGeckoError
from app.market.freshness import SOURCE_COINGECKO
from app.market.ticks import Tick

logger = logging.getLogger(__name__)

POLLED_PRICE_DIGITS = 8

FetchPrices = Callable[[list[str]], Awaitable[dict[str, dict]]]


def tick_from_simple_price(coin_id: str, entry: dict) -> Tick | None:
    """{"usd": 46683.95, "usd_24h_change": -2.52, "last_updated_at": 1797270833} -> Tick, or None."""
    price = upstream_amount(entry.get("usd"))
    updated = entry.get("last_updated_at")
    if price is None or price == 0 or not isinstance(updated, (int, Decimal)) or isinstance(updated, bool):
        return None
    price = round_significant(price, POLLED_PRICE_DIGITS)
    moment = datetime.fromtimestamp(int(updated), UTC)
    # open_24h = price / (1 + change/100): the price 24 h ago, the same way the
    # simulated market keeps its baseline. No change given (MATIC) -> None,
    # and the market state keeps the coin's last known change.
    open_24h = None
    change = entry.get("usd_24h_change")
    if isinstance(change, (int, Decimal)) and not isinstance(change, bool):
        factor = 1 + Decimal(change) / 100
        if factor > 0:
            open_24h = MONEY_CONTEXT.divide(price, factor)
    return Tick(coin_id, price, moment, SOURCE_COINGECKO, open_24h)


class PollingFeed:
    name = "coingecko"

    def __init__(self, coin_ids: list[str], fetch_prices: FetchPrices, interval_seconds: float = 60.0):
        self.coin_ids = list(coin_ids)
        self.fetch_prices = fetch_prices
        self.interval_seconds = interval_seconds
        self.polls = 0
        self.failures = 0
        self._failing = False

    async def ticks(self) -> AsyncIterator[Tick]:
        loop = asyncio.get_running_loop()
        next_poll = loop.time()
        while True:
            for tick in await self.poll_once():
                yield tick
            # A fixed schedule (start + n x interval), like the simulated feed:
            # a slow call doesn't push every later poll back.
            next_poll = next_poll + self.interval_seconds
            delay = next_poll - loop.time()
            if delay < 0:
                next_poll = loop.time()
                delay = 0
            await asyncio.sleep(delay)

    async def poll_once(self) -> list[Tick]:
        if len(self.coin_ids) == 0:
            return []
        try:
            prices = await self.fetch_prices(self.coin_ids)
        except CoinGeckoError as error:
            self.failures = self.failures + 1
            if not self._failing:
                logger.warning("CoinGecko prices unavailable (%s); the polled prices will go stale.", error)
                self._failing = True
            return []
        if self._failing:
            logger.info("CoinGecko prices are back.")
            self._failing = False
        self.polls = self.polls + 1
        ticks = []
        for coin_id in self.coin_ids:
            entry = prices.get(coin_id)
            if entry is None:
                continue
            tick = tick_from_simple_price(coin_id, entry)
            if tick is not None:
                ticks.append(tick)
        return ticks

    def summary(self) -> str:
        return f"coingecko: {self.polls} polls, {self.failures} failed"
