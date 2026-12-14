"""
THE SIMULATED MARKET: the apps' random walk, ported to Python.

Ported from the Android app (core/prices/PriceTicker.kt and PriceSeed.kt),
number for number, so a phone sees the same kind of market it always did,
now from the server:

    every step, for every coin:
        shock = uniform(-volatility, +volatility)
        pull  = (anchor - price) / anchor * REVERSION
        price = price * (1 + shock + pull)

  - VOLATILITY PER COIN, measured from the coin's own 7-day sparkline (the
    mean step of that series), clamped to 0.04 % .. 0.6 %. Android's first
    version gave every coin the same ±1.5 % and Tether reached $1.11 within
    a minute; "the constant is the bug".
  - PULLED BACK TO THE ANCHOR (the seed price) by 4 % of the gap each step.
    A free random walk compounds: after an hour Bitcoin is at $40k or $110k.
    The pull makes it a discrete Ornstein-Uhlenbeck process: lively, level.
  - THE 24 h CHANGE comes from a fixed BASELINE (the price 24 hours ago,
    worked out once from the starting price and its 24 h change), never
    from adding up steps. See app/market/ticks.py.

WHY ANDROID'S MODEL AND NOT iOS'S
The two apps differ. iOS takes volatility from |24 h change| / 3 and has a
minimum price of 0.0001, which is ABOVE Shiba Inu's price (0.0000241): on
iOS, SHIB's first tick jumps it to 0.0001 (+315 %). Android's model is the
one that was fixed after looking at the screen (docs/PHASE_2_SUMMARY.md,
Findings).

DIFFERENCES FROM THE APPS, ON PURPOSE
  - Prices are DECIMALS rounded to 7 significant digits (an exchange quotes
    a price on a tick grid; 7 digits is Coinbase's BTC-USD grid, $0.01).
    The walk itself runs on floats, like the apps: it's a simulation, and
    the result is made exact before it leaves this file.
  - The random generator is passed in (random.Random(seed)): the same seed
    gives the same market, so a test can assert an exact price, which is
    what Android does with an injected kotlin.random.Random.
  - The minimum price is 1e-8 (Android's MIN_PRICE), not iOS's 1e-4.
"""

import asyncio
import math
import random
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from decimal import ROUND_HALF_EVEN, Decimal

from app.core import clock
from app.domain.money import MAX_FRACTION_DIGITS, MONEY_CONTEXT
from app.market.ticks import Tick

SOURCE = "simulated"

# --- The apps' constants (PriceTicker.kt / PriceSeed.kt) --------------------
REVERSION = 0.04  # how hard each step is pulled back to the anchor
DEFAULT_VOLATILITY = 0.003  # a coin with no usable history
MIN_VOLATILITY = 0.0004  # below this a row looks frozen, not stable
MAX_VOLATILITY = 0.006  # above this the walk stops reading as a price
MIN_PRICE = Decimal("0.00000001")  # a price never reaches zero

# --- Ours --------------------------------------------------------------------
PRICE_SIGNIFICANT_DIGITS = 7
_SMALLEST_STEP = Decimal(1).scaleb(-MAX_FRACTION_DIGITS)  # 1e-18: NUMERIC(38, 18)'s last digit


def volatility_of(sparkline: list[float]) -> float:
    """
    How far a coin typically moves in one step: the MEAN ABSOLUTE RELATIVE
    STEP of its own 7-day series, clamped. Bitcoin's seed gives ~0.29 %,
    Solana's ~0.88 % (clamped to 0.6 %), the stablecoins far below 0.04 %
    (clamped up, so their rows still visibly tick).
    """
    if len(sparkline) < 2:
        return DEFAULT_VOLATILITY
    total = 0.0
    count = 0
    for index in range(1, len(sparkline)):
        previous = sparkline[index - 1]
        current = sparkline[index]
        if previous <= 0:
            continue  # a step from zero has no relative size
        total = total + abs(current - previous) / previous
        count = count + 1
    if count == 0:
        return DEFAULT_VOLATILITY
    average = total / count
    return min(max(average, MIN_VOLATILITY), MAX_VOLATILITY)


def baseline_of(price: Decimal, change_24h_pct: float) -> Decimal:
    """
    The price 24 hours ago, implied by a price and its 24 h change:

        price = baseline * (1 + pct/100)   =>   baseline = price / (1 + pct/100)

    A coin "down 100 %" would divide by zero: fall back to the price itself
    (the apps' guard; the divisor is outside data).
    """
    factor = Decimal(1) + Decimal(repr(change_24h_pct)) / 100
    if factor <= 0:
        return price
    return MONEY_CONTEXT.divide(price, factor)


def round_price(value: float) -> Decimal:
    """
    A float from the walk -> an exact price on a 7-significant-digit grid:

        67240.537123   -> 67240.54
        0.000024123456 -> 0.00002412346

    Never below MIN_PRICE, never more than 18 decimal places (the column's).
    """
    if not math.isfinite(value) or value <= 0:
        return MIN_PRICE
    exact = Decimal(repr(value))
    step = Decimal(1).scaleb(exact.adjusted() - (PRICE_SIGNIFICANT_DIGITS - 1))
    if step < _SMALLEST_STEP:
        step = _SMALLEST_STEP
    rounded = exact.quantize(step, rounding=ROUND_HALF_EVEN, context=MONEY_CONTEXT)
    if rounded < MIN_PRICE:
        return MIN_PRICE
    return rounded


def next_price(price: Decimal, anchor: float, volatility: float, rng: random.Random) -> Decimal:
    """One step of the walk (PriceTicker.next, Android)."""
    current = float(price)
    shock = rng.uniform(-volatility, volatility)
    pull = 0.0
    if anchor > 0:
        pull = (anchor - current) / anchor * REVERSION
    return round_price(current * (1.0 + shock + pull))


@dataclass
class SimulatedCoin:
    """What the walk needs to know about one coin (PriceSeed, plus where it is now)."""

    coin_id: str
    price: Decimal  # where it is now (moves every step)
    anchor: float  # where it's pulled back to: the seed price
    baseline: Decimal  # the price "24 hours ago", fixed for the whole run
    volatility: float


def simulated_coin(
    coin_id: str,
    sparkline_7d: list[float],
    price: Decimal | None,
    change_24h_pct: float,
) -> SimulatedCoin | None:
    """
    One coin, ready to walk, from the catalogue's sparkline and the latest
    known price (a new leader continues from where the last one stopped).

    The ANCHOR is the sparkline's last point: the seed check (Phase 1) makes
    it equal the seed price, and the catalogue keeps it while the live price
    wanders. With no price yet, the coin starts AT its anchor. With neither,
    there's nothing to simulate: None.
    """
    anchor = None
    if len(sparkline_7d) > 0 and sparkline_7d[-1] > 0:
        anchor = sparkline_7d[-1]
    if price is None:
        if anchor is None:
            return None
        start = round_price(anchor)
        return SimulatedCoin(coin_id, start, anchor, start, volatility_of(sparkline_7d))
    if anchor is None:
        anchor = float(price)
    return SimulatedCoin(
        coin_id=coin_id,
        price=price,
        anchor=anchor,
        baseline=baseline_of(price, change_24h_pct),
        volatility=volatility_of(sparkline_7d),
    )


Sleep = Callable[[float], Awaitable[None]]


class SimulatedFeed:
    """
    Moves EVERY coin once per step (the apps' tick), forever.

        feed = SimulatedFeed(coins, step_seconds=1.0, rng=random.Random(7))
        async for tick in feed.ticks(): ...

    `step()` is the pure part (one step, no waiting), used by ticks() and by
    the tests, which drive the market without a clock: Android's
    `tickOnce()`, internal for the same reason.
    """

    name = SOURCE

    def __init__(
        self,
        coins: list[SimulatedCoin],
        step_seconds: float,
        rng: random.Random,
        sleep: Sleep = asyncio.sleep,
        now: Callable[[], datetime] | None = None,
    ):
        self.coins = coins
        self.step_seconds = step_seconds
        self.rng = rng
        self._sleep = sleep
        self._now = now

    def step(self) -> list[Tick]:
        """Every coin one step further. All ticks of a step share one time."""
        if self._now is not None:
            moment = self._now()
        else:
            moment = clock.utc_now()
        ticks = []
        for coin in self.coins:
            coin.price = next_price(coin.price, coin.anchor, coin.volatility, self.rng)
            ticks.append(
                Tick(
                    coin_id=coin.coin_id,
                    price=coin.price,
                    exchange_time=moment,
                    source=SOURCE,
                    open_24h=coin.baseline,
                )
            )
        return ticks

    async def ticks(self) -> AsyncIterator[Tick]:
        """
        One step every `step_seconds`, on a FIXED SCHEDULE (start + n * step),
        not "sleep(step) after each step": that would drift by the time each
        step takes. If we fall behind (a slow machine), we skip ahead instead
        of bursting to catch up: a market doesn't owe anyone missed ticks.
        """
        loop = asyncio.get_running_loop()
        next_at = loop.time()
        while True:
            next_at = next_at + self.step_seconds
            delay = next_at - loop.time()
            if delay > 0:
                await self._sleep(delay)
            else:
                next_at = loop.time()
                await self._sleep(0)  # still give the other tasks a turn
            for tick in self.step():
                yield tick
