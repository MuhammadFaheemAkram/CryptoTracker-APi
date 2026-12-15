"""
A TICK and a FEED: the one interface every price source implements.

    MarketFeed.ticks()  ->  Tick, Tick, Tick, ...   (forever)

A Tick is ONE price for ONE coin at ONE moment, as a source reports it. The
ingester doesn't care where it came from:

    Phase 2   SimulatedFeed   the apps' random walk (app/market/simulated_feed.py)
    Phase 3   CoinbaseFeed    an exchange's public WebSocket (app/market/coinbase_feed.py)
              PollingFeed     CoinGecko asked every 60 s, for coins the
                              exchange doesn't list, and as everyone's
                              fallback (app/market/polling_feed.py)
              CombinedFeed    several feeds as one stream (app/market/combined_feed.py)

Android analogy: exactly the apps' plan. Both apps' roadmaps say "a real
WebSocket behind the same interface; the pipelines should not change shape
at all". MarketFeed is that interface, on the server, and the ingester is
the pipeline that doesn't change.

open_24h: the coin's price 24 hours ago, if the source knows it (Coinbase's
ticker sends `open_24h`; the simulated market knows its baseline). The 24 h
change is always computed FROM it and the current price (app/market/state.py),
never added up tick by tick: the apps' PriceTicker documents why (accumulated
drift reads +40 % while the price has barely moved).

is_repeat (Phase 3): the source says "NO new trade since; the last price still
stands" (Coinbase's heartbeat, every second, for a coin nobody traded). A
repeat never MOVES a price: it only proves the price we hold is still
current, so its age stays honest (a quiet coin is not a stale one).

size (Phase 5): how much changed hands in this trade (0.0042 BTC), when the
source says (Coinbase's ticker `last_size`). It becomes the minute candle's
volume. Polled prices and the simulated market have none: a price, not a trade.
"""

from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Protocol


@dataclass(frozen=True, slots=True)
class Tick:
    coin_id: str
    price: Decimal
    exchange_time: datetime  # when the price was TRUE, by the source's clock
    source: str  # "simulated", "coinbase", "coingecko"
    open_24h: Decimal | None = None  # the price 24 hours ago, when the source knows it
    is_repeat: bool = False  # "no new trade since": confirms the price, never moves it
    size: Decimal | None = None  # the trade's size in the coin itself, when the source says


class MarketFeed(Protocol):
    """Anything that produces ticks. `name` goes into logs ("simulated")."""

    name: str

    def ticks(self) -> AsyncIterator[Tick]:
        """An endless stream of ticks. Cancel the task to stop it."""
        ...
