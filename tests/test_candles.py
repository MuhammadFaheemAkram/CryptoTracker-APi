"""
Phase 5, the pure part (app/market/candles.py): buckets, the minute builder's
merge rule, the exchanges' formats, the chart windows. No database.
"""

import random
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from hypothesis import given, settings as hypothesis_settings
from hypothesis import strategies as st

from app.core.config import settings
from app.market.candles import (
    DAY,
    HOUR,
    MINUTE,
    RANGES,
    CandleBuilder,
    candles_from_points,
    chart_window,
    floor_to,
    parse_coinbase_candles,
    resolution_label,
    width_for_all,
)


def at(text: str) -> datetime:
    return datetime.fromisoformat(text)


def test_buckets_line_up_on_utc_midnight_and_weeks_start_on_monday():
    moment = at("2026-12-15T13:47:31.250+00:00")  # a Tuesday
    assert floor_to(moment, MINUTE) == at("2026-12-15T13:47:00+00:00")
    assert floor_to(moment, timedelta(minutes=5)) == at("2026-12-15T13:45:00+00:00")
    assert floor_to(moment, timedelta(hours=4)) == at("2026-12-15T12:00:00+00:00")
    assert floor_to(moment, DAY) == at("2026-12-15T00:00:00+00:00")
    assert floor_to(moment, 7 * DAY) == at("2026-12-14T00:00:00+00:00")  # Monday
    # A time with another offset lands in the same UTC bucket.
    assert floor_to(at("2026-12-15T14:47:31+01:00"), HOUR) == at("2026-12-15T13:00:00+00:00")


def test_a_minute_takes_its_open_and_close_by_time_not_by_arrival():
    builder = CandleBuilder()
    builder.add("bitcoin", Decimal("101"), at("2026-12-15T12:00:30+00:00"), Decimal("0.5"))
    builder.add("bitcoin", Decimal("99"), at("2026-12-15T12:00:05+00:00"), None)  # late: earlier time
    builder.add("bitcoin", Decimal("104"), at("2026-12-15T12:00:50+00:00"), Decimal("0.25"))
    builder.add("bitcoin", Decimal("102"), at("2026-12-15T12:00:40+00:00"), None)  # late: not the last
    builder.add("bitcoin", Decimal("200"), at("2026-12-15T12:01:00+00:00"), None)  # the next minute
    first, second = builder.take()
    assert (first.open, first.high, first.low, first.close, first.volume) == (
        Decimal("99"), Decimal("104"), Decimal("99"), Decimal("104"), Decimal("0.75"))
    assert first.open_at == at("2026-12-15T12:00:05+00:00")
    assert second.bucket_start == at("2026-12-15T12:01:00+00:00")
    assert builder.pending() == 0 and builder.take() == []


def test_a_failed_write_puts_its_minutes_back_merged_with_what_came_meanwhile():
    builder = CandleBuilder()
    builder.add("ethereum", Decimal("10"), at("2026-12-15T12:00:10+00:00"), Decimal("1"))
    taken = builder.take()
    builder.add("ethereum", Decimal("12"), at("2026-12-15T12:00:20+00:00"), Decimal("2"))
    builder.put_back(taken)
    (candle,) = builder.take()
    assert (candle.open, candle.close, candle.high, candle.low, candle.volume) == (
        Decimal("10"), Decimal("12"), Decimal("12"), Decimal("10"), Decimal("3"))


prices = st.lists(
    st.tuples(st.integers(0, 59_999), st.integers(1, 10_000), st.one_of(st.none(), st.integers(0, 100))),
    min_size=1, max_size=40,
)


@hypothesis_settings(max_examples=150, deadline=None)
@given(prices, st.integers(1, 6), st.randoms(use_true_random=False))
def test_partial_minutes_merge_to_the_same_candle_in_any_order(ticks, writes, rng):
    """However the prices are split between writes and in whatever order the writes merge: one candle."""
    start = at("2026-12-15T12:00:00+00:00")
    whole = CandleBuilder()
    parts = [CandleBuilder() for _ in range(writes)]
    for millis, price, size in ticks:
        moment = start + timedelta(milliseconds=millis)
        size_value = None if size is None else Decimal(size)
        whole.add("bitcoin", Decimal(price), moment, size_value)
        rng.choice(parts).add("bitcoin", Decimal(price), moment, size_value)
    (expected,) = whole.take()
    partials = []
    for part in parts:
        partials.extend(part.take())
    rng.shuffle(partials)
    merged = partials[0]
    for other in partials[1:]:
        merged.merge(other)
    assert (merged.high, merged.low, merged.volume) == (expected.high, expected.low, expected.volume)
    assert (merged.open_at, merged.close_at) == (expected.open_at, expected.close_at)
    # Two prices at the very same instant: either may open/close, but only those.
    opens = {Decimal(price) for millis, price, _ in ticks if start + timedelta(milliseconds=millis) == expected.open_at}
    closes = {Decimal(price) for millis, price, _ in ticks if start + timedelta(milliseconds=millis) == expected.close_at}
    assert merged.open in opens and merged.close in closes


def test_coinbase_rows_are_low_high_open_close_and_bad_rows_are_skipped():
    body = [
        [1797356460, Decimal("44849"), Decimal("44889.56"), Decimal("44870.31"), Decimal("44865.19"), Decimal("17.27")],
        [1797356400, Decimal("44854.7"), Decimal("44915.46"), Decimal("44865.78"), Decimal("44909.56"), Decimal("10.9")],
        [1797356520, Decimal("10"), Decimal("5"), Decimal("7"), Decimal("7"), Decimal("1")],  # low above high
        [1797356580, Decimal("1"), Decimal("2")],  # too short
        "nonsense",
        [1797356640, 44000, 44100, 44050, 44060, Decimal("-1")],  # ints are fine; a negative volume is dropped
    ]
    candles, skipped = parse_coinbase_candles(body)
    assert skipped == 3
    assert [candle.bucket_start for candle in candles] == [
        at("2026-12-15T17:40:00+00:00"), at("2026-12-15T17:41:00+00:00"), at("2026-12-15T17:44:00+00:00")]
    first = candles[0]
    assert (first.open, first.high, first.low, first.close, first.volume) == (
        Decimal("44865.78"), Decimal("44915.46"), Decimal("44854.7"), Decimal("44909.56"), Decimal("10.9"))
    assert candles[2].volume is None and candles[2].open == Decimal("44050")


def test_coingecko_price_points_become_one_candle_per_bucket():
    base = int(at("2026-12-15T10:00:00+00:00").timestamp() * 1000)
    points = [
        [base + 3_000_000, Decimal("3")],   # 10:50
        [base + 600_000, Decimal("1")],     # 10:10
        [base + 1_800_000, Decimal("5")],   # 10:30
        [base + 3_900_000, Decimal("7")],   # 11:05
        [base, Decimal("-1")],              # not a price
        ["x", Decimal("1")],
    ]
    first, second = candles_from_points(points, HOUR)
    assert first.bucket_start == at("2026-12-15T10:00:00+00:00")
    assert (first.open, first.high, first.low, first.close, first.volume) == (
        Decimal("1"), Decimal("5"), Decimal("1"), Decimal("3"), None)
    assert (second.open, second.close) == (Decimal("7"), Decimal("7"))


def test_a_chart_shows_closed_buckets_and_says_when_the_next_one_comes():
    now = at("2026-12-15T12:07:30+00:00")
    window = chart_window(RANGES["1D"], now)
    assert window.end == at("2026-12-15T12:05:00+00:00")
    assert window.start == at("2026-12-14T12:05:00+00:00")
    assert window.next_update_at == at("2026-12-15T12:10:00+00:00") + timedelta(seconds=settings.chart_minute_grace_seconds)
    assert (window.end - window.start) / window.width == 288

    # Just after a minute closes, within the grace: that minute isn't shown yet.
    live = chart_window(RANGES["LIVE"], at("2026-12-15T12:08:03+00:00"))
    assert live.end == at("2026-12-15T12:07:00+00:00") and (live.end - live.start) / live.width == 60

    hourly = chart_window(RANGES["7D"], at("2026-12-15T12:00:15+00:00"))  # inside the roll-up grace
    assert hourly.end == at("2026-12-15T11:00:00+00:00") and (hourly.end - hourly.start) / hourly.width == 168
    month = chart_window(RANGES["1M"], at("2026-12-15T12:30:00+00:00"))
    assert month.end == at("2026-12-15T12:00:00+00:00") and (month.end - month.start) / month.width == 180
    year = chart_window(RANGES["1Y"], at("2026-12-15T12:30:00+00:00"))
    assert year.end == at("2026-12-15T00:00:00+00:00") and (year.end - year.start) / year.width == 365


def test_all_picks_the_smallest_bucket_that_fits_366_points():
    now = at("2026-12-15T12:00:00+00:00")
    assert width_for_all(at("2026-06-01T00:00:00+00:00"), now) == DAY
    assert width_for_all(at("2025-06-01T00:00:00+00:00"), now) == 2 * DAY
    assert width_for_all(at("2015-07-20T00:00:00+00:00"), now) == 14 * DAY  # Bitcoin on Coinbase
    window = chart_window(RANGES["ALL"], now, first=at("2015-07-20T00:00:00+00:00"))
    assert (window.end - window.start) / window.width <= 366
    assert window.start <= at("2015-07-20T00:00:00+00:00") < window.start + window.width
    # The last bucket ends at the last closed day, whatever the bucket size.
    assert window.end == at("2026-12-15T00:00:00+00:00") == window.origin
    assert window.next_update_at == at("2026-12-16T00:00:00+00:00") + timedelta(seconds=settings.chart_rollup_grace_seconds)
    assert [resolution_label(width) for width in (MINUTE, 5 * MINUTE, 4 * HOUR, DAY, 14 * DAY)] == ["1m", "5m", "4h", "1d", "14d"]


def test_every_range_stays_within_366_points():
    rng = random.Random(5)
    for _ in range(50):
        now = datetime(2026, 1, 1, tzinfo=UTC) + timedelta(seconds=rng.randint(0, 365 * 86_400))
        first = now - timedelta(days=rng.randint(1, 6000))
        for chart in RANGES.values():
            window = chart_window(chart, now, first)
            assert 0 < (window.end - window.start) / window.width <= 366
            assert window.next_update_at > now
