"""
CANDLES, the pure part (Phase 5): time buckets, the minute builder, and the
chart ranges. No database, no network: everything here is tested with plain
values (tests/test_candles.py).

THE MINUTE BUILDER, IN THE LEADER'S MEMORY

    MarketState accepts a price ──> CandleBuilder.add(coin, price, time, size)
                                         │  one open candle per (coin, minute)
         every 5 s (with quotes_latest)  ▼
                                    take() ──> one multi-row upsert into candles_1m

The ingester gets up to thousands of prices a second. Writing a row for each
would be thousands of writes a second; adding them up in memory and writing
each open minute every 5 s is ~32 rows per write, whatever the trade rate.

THE MERGE RULE (why a minute can be written many times, in any order)
The same minute is written every 5 s while it's open, by a new leader after
a takeover, and once more if a write fails and is retried. Each write
carries a PARTIAL candle, and partial candles combine like this:

    open    the one whose first price is EARLIER (open_at)
    close   the one whose last price is LATER (close_at)
    high    the higher        low    the lower
    volume  added up (NULL + x = x: some sources don't report sizes)

The order of the writes doesn't matter (except volume, added once per
write: a write that fails after committing would count twice, which is
why the exchange's own candle replaces ours later, app/services/candle_sync.py).
The SQL upsert in app/ingester/candle_store.py is the same rule, column by
column.

WHICH PRICES BECOME CANDLES: the ones the market ACCEPTED. A fat-finger tick
held by the bad-tick filter, a fallback's price while the primary is fresh, or
a heartbeat repeating a trade are not new trades of the coin's price series.

CHART RANGES

    range  window      reads        bucket   points
    LIVE   1 hour      candles_1m   1 min      60   the app's live chart starts full
    1D     24 hours    candles_1m   5 min     288
    7D     7 days      candles_1h   1 hour    168
    1M     30 days     candles_1h   4 hours   180
    1Y     365 days    candles_1d   1 day     365
    ALL    since the   candles_1d   1, 2, 7, 14 or 30 days: the smallest
           first day                that gives at most 366 points; these
                                    buckets END at yesterday's midnight
                                    (found in the live check: aligned on a
                                    fixed origin, the last closed 14-day
                                    bucket could be two weeks old)

A chart shows CLOSED buckets only: a bucket is shown once it ended and its
writer has had time to write it (the GRACE: the ingester writes minutes
every 5 s, the worker rolls up hours and days every minute). The phone adds
the live price from its stream (docs/STREAM_PROTOCOL.md) after the last point.
So a chart only changes when its next bucket closes, and can be cached until
exactly then (app/services/chart_service.py).
"""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from app.core.config import settings

MINUTE = timedelta(minutes=1)
HOUR = timedelta(hours=1)
DAY = timedelta(days=1)

# date_bin's origin for every bucket: a Monday at midnight UTC, so 7-day
# buckets start on Mondays, and every smaller bucket lines up with midnight.
BUCKET_ORIGIN = datetime(2001, 1, 1, tzinfo=UTC)

# The most points a chart has (1Y: 365 days, plus a leap day).
MAX_POINTS = 366


def floor_to(moment: datetime, width: timedelta) -> datetime:
    """The start of the bucket of `width` that holds `moment` (UTC, aligned on BUCKET_ORIGIN)."""
    steps = (moment - BUCKET_ORIGIN) // width
    return BUCKET_ORIGIN + steps * width


def floor_minute(moment: datetime) -> datetime:
    return floor_to(moment, MINUTE)


def backfill_enabled() -> bool:
    """History from the exchanges: by default only with the real market."""
    if settings.candle_backfill is not None:
        return settings.candle_backfill
    return settings.market_feed == "live"


# --------------------------------------------------------------------------- the builder


@dataclass(slots=True)
class PartialCandle:
    """One coin's minute as far as one writer has seen it. Mutable: it grows with each price."""

    coin_id: str
    bucket_start: datetime
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    open_at: datetime
    close_at: datetime
    volume: Decimal | None = None

    def add(self, price: Decimal, at: datetime, size: Decimal | None) -> None:
        if at < self.open_at:
            self.open = price
            self.open_at = at
        if at >= self.close_at:
            self.close = price
            self.close_at = at
        if price > self.high:
            self.high = price
        if price < self.low:
            self.low = price
        if size is not None:
            self.volume = size if self.volume is None else self.volume + size

    def merge(self, other: "PartialCandle") -> None:
        """Combine another partial candle of the same minute (the merge rule above)."""
        if other.open_at < self.open_at:
            self.open = other.open
            self.open_at = other.open_at
        if other.close_at >= self.close_at:
            self.close = other.close
            self.close_at = other.close_at
        if other.high > self.high:
            self.high = other.high
        if other.low < self.low:
            self.low = other.low
        if other.volume is not None:
            self.volume = other.volume if self.volume is None else self.volume + other.volume


class CandleBuilder:
    """The open minutes, per coin, since the last write. One writer (the leader's event loop): no lock."""

    def __init__(self):
        self._open: dict[tuple[str, datetime], PartialCandle] = {}
        self.prices = 0  # prices added (for the leader's log line)

    def add(self, coin_id: str, price: Decimal, at: datetime, size: Decimal | None = None) -> None:
        bucket = floor_minute(at)
        key = (coin_id, bucket)
        candle = self._open.get(key)
        self.prices = self.prices + 1
        if candle is None:
            self._open[key] = PartialCandle(coin_id, bucket, price, price, price, price, at, at, size)
            return
        candle.add(price, at, size)

    def take(self) -> list[PartialCandle]:
        """Every partial candle since the last take, sorted (the same rows give the same statement)."""
        candles = []
        for key in sorted(self._open):
            candles.append(self._open[key])
        self._open = {}
        return candles

    def put_back(self, candles: list[PartialCandle]) -> None:
        """The write failed: these go back, merged with whatever arrived meanwhile."""
        for candle in candles:
            key = (candle.coin_id, candle.bucket_start)
            current = self._open.get(key)
            if current is None:
                self._open[key] = candle
            else:
                candle.merge(current)
                self._open[key] = candle

    def pending(self) -> int:
        return len(self._open)


# --------------------------------------------------------------------------- the exchanges' candles


@dataclass(frozen=True, slots=True)
class ExchangeCandle:
    """A closed bucket as an exchange (or CoinGecko) reports it: final numbers."""

    bucket_start: datetime
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal | None


def consistent(open_: Decimal, high: Decimal, low: Decimal, close: Decimal) -> bool:
    """The same check as the tables' ohlc_consistent constraint: one bad row must not fail a batch."""
    return low > 0 and low <= open_ and low <= close and high >= open_ and high >= close


def as_decimal(value: object) -> Decimal | None:
    """A JSON number parsed with parse_float=Decimal (or an int) -> Decimal; anything else -> None."""
    if isinstance(value, bool):
        return None
    if isinstance(value, Decimal):
        return value if value.is_finite() else None
    if isinstance(value, int):
        return Decimal(value)
    return None


def parse_coinbase_candles(body: object) -> tuple[list[ExchangeCandle], int]:
    """
    Coinbase's /products/{id}/candles: newest first, one array per bucket:
        [time (unix seconds), low, high, open, close, volume]
    Note the ORDER: low and high come before open. Returns (candles oldest
    first, rows skipped as malformed or inconsistent).
    """
    candles = []
    skipped = 0
    if not isinstance(body, list):
        return [], 0
    for row in body:
        if not isinstance(row, list) or len(row) < 6 or not isinstance(row[0], int) or isinstance(row[0], bool):
            skipped = skipped + 1
            continue
        low, high, open_, close, volume = (as_decimal(row[1]), as_decimal(row[2]), as_decimal(row[3]),
                                           as_decimal(row[4]), as_decimal(row[5]))
        if low is None or high is None or open_ is None or close is None or not consistent(open_, high, low, close):
            skipped = skipped + 1
            continue
        if volume is not None and volume < 0:
            volume = None
        candles.append(ExchangeCandle(datetime.fromtimestamp(row[0], tz=UTC), open_, high, low, close, volume))
    candles.sort(key=lambda candle: candle.bucket_start)
    return candles, skipped


def candles_from_points(points: object, width: timedelta) -> list[ExchangeCandle]:
    """
    CoinGecko's market chart gives PRICES at moments ([unix ms, price]), not
    candles. Each bucket's points become one candle (open = first point,
    close = last). No volume: CoinGecko's `total_volumes` is a rolling 24 h
    figure, not the bucket's.
    """
    buckets: dict[datetime, list[tuple[datetime, Decimal]]] = {}
    if not isinstance(points, list):
        return []
    for point in points:
        if not isinstance(point, list) or len(point) < 2 or not isinstance(point[0], int):
            continue
        price = as_decimal(point[1])
        if price is None or price <= 0:
            continue
        moment = datetime.fromtimestamp(point[0] / 1000, tz=UTC)
        buckets.setdefault(floor_to(moment, width), []).append((moment, price))
    candles = []
    for bucket_start in sorted(buckets):
        prices = sorted(buckets[bucket_start])
        values = [price for _, price in prices]
        candles.append(ExchangeCandle(bucket_start, values[0], max(values), min(values), values[-1], None))
    return candles


# --------------------------------------------------------------------------- chart ranges


@dataclass(frozen=True, slots=True)
class ChartRange:
    name: str
    span: timedelta | None  # None: since the first candle (ALL)
    table: str  # "1m", "1h", "1d": which candles it reads
    width: timedelta | None  # the bucket; None: chosen from the span (ALL)

    @property
    def grace_seconds(self) -> float:
        """How long after a bucket ends before it's written (and shown)."""
        if self.table == "1m":
            return settings.chart_minute_grace_seconds
        return settings.chart_rollup_grace_seconds


RANGES: dict[str, ChartRange] = {
    "LIVE": ChartRange("LIVE", HOUR, "1m", MINUTE),
    "1D": ChartRange("1D", DAY, "1m", timedelta(minutes=5)),
    "7D": ChartRange("7D", 7 * DAY, "1h", HOUR),
    "1M": ChartRange("1M", 30 * DAY, "1h", timedelta(hours=4)),
    "1Y": ChartRange("1Y", 365 * DAY, "1d", DAY),
    "ALL": ChartRange("ALL", None, "1d", None),
}

ALL_WIDTHS = [DAY, 2 * DAY, 7 * DAY, 14 * DAY, 30 * DAY]


def width_for_all(first: datetime, end: datetime) -> timedelta:
    """The smallest bucket that draws everything since `first` in at most MAX_POINTS points."""
    for width in ALL_WIDTHS:
        if (end - floor_to(first, width)) / width <= MAX_POINTS:
            return width
    return ALL_WIDTHS[-1]


def resolution_label(width: timedelta) -> str:
    """5 minutes -> "5m", 4 hours -> "4h", 7 days -> "7d"."""
    seconds = int(width.total_seconds())
    if seconds % 86_400 == 0:
        return f"{seconds // 86_400}d"
    if seconds % 3600 == 0:
        return f"{seconds // 3600}h"
    return f"{seconds // 60}m"


@dataclass(frozen=True, slots=True)
class ChartWindow:
    """What one chart shows: buckets of `width` from `start` (included) to `end` (excluded)."""

    start: datetime
    end: datetime
    width: timedelta
    next_update_at: datetime  # when the next bucket will be shown: the chart can be cached until then
    origin: datetime = BUCKET_ORIGIN  # what the buckets line up on (date_bin's origin)


def chart_window(chart: ChartRange, now: datetime, first: datetime | None = None) -> ChartWindow:
    """
    The closed buckets of a range at `now`. `first` (ALL only) is the coin's
    first day candle; without one, ALL is an empty year.

        1D at 12:07:30, grace 8 s:  end = floor(12:07:22, 5 min) = 12:05
                                    start = 12:05 yesterday
                                    next update at 12:10:08 (12:10 + grace)
    """
    grace = timedelta(seconds=chart.grace_seconds)
    if chart.width is None:
        # ALL: buckets of several days, lined up so the last one ends at the
        # last closed day. Rebuilt daily (each day shifts every bucket by one).
        end = floor_to(now - grace, DAY)
        oldest = first or end - 365 * DAY
        width = width_for_all(oldest, end)
        buckets = -((oldest - end) // width)  # ceil((end - oldest) / width)
        start = end - max(1, buckets) * width
        return ChartWindow(start, end, width, end + DAY + grace, origin=end)
    width = chart.width
    end = floor_to(now - grace, width)
    start = end - chart.span
    return ChartWindow(start, end, width, end + width + grace)
