"""
Phase 5: GET /v1/market/coins/{id}/chart?range=... (app/services/chart_service.py):
the right table and bucket per range, closed buckets only, the Redis cache
until the next bucket (and its generation), ETag / 304 / gzip, one build per
process, Redis down, errors.
"""

import asyncio
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from sqlalchemy import update

from app.core.redis_client import get_redis
from app.market.candles import DAY, HOUR, MINUTE, floor_to
from app.models import Coin, DayCandle, HourCandle, MinuteCandle
from app.services.candle_sync import bump_generations
from tests.conftest import API, FROZEN_NOW, TestSessionLocal

CHART = API + "/market/coins/{}/chart"


def money(value: int | float | str) -> Decimal:
    return Decimal(str(value))


@pytest.fixture
async def history(market):
    """
    Bitcoin: minutes from 10:00 to 12:00 (the open one included), close =
    100 + minute index; hours for 40 days; days since 2015-07-20.
    """
    async with TestSessionLocal() as session:
        start = floor_to(FROZEN_NOW, HOUR) - 2 * HOUR
        for index in range(121):
            bucket = start + index * MINUTE
            close = money(100 + index)
            session.add(MinuteCandle(coin_id="bitcoin", bucket_start=bucket, open=close - 1, high=close + 5,
                                     low=close - 3, close=close, volume=money("0.5"), open_at=bucket, close_at=bucket))
        this_hour = floor_to(FROZEN_NOW, HOUR)
        for index in range(40 * 24):
            bucket = this_hour - (40 * 24 - index) * HOUR
            value = money(1000 + index)
            session.add(HourCandle(coin_id="bitcoin", bucket_start=bucket, open=value, high=value + 1,
                                   low=value - 1, close=value, volume=None))
        day = datetime(2015, 7, 20, tzinfo=UTC)
        index = 0
        while day < floor_to(FROZEN_NOW, DAY):
            value = money(250 + index)
            session.add(DayCandle(coin_id="bitcoin", bucket_start=day, open=value, high=value, low=value, close=value,
                                  volume=money(10)))
            day = day + DAY
            index = index + 1
        await session.commit()


async def test_1d_draws_five_minute_buckets_of_closed_minutes_only(client, history):
    response = await client.get(CHART.format("bitcoin"), params={"range": "1D"})
    assert response.status_code == 200
    body = response.json()
    assert (body["coinId"], body["currency"], body["range"], body["resolution"]) == ("bitcoin", "USD", "1D", "5m")
    assert body["to"] == "2026-12-13T12:00:00.000Z"  # the 12:00 minute is still open
    assert body["from"] == "2026-12-12T12:00:00.000Z"
    assert body["nextUpdateAt"] == "2026-12-13T12:05:08.000Z"
    points = body["points"]
    assert len(points) == 24  # 10:00 .. 11:55
    assert points[0] == {"time": "2026-12-13T10:00:00.000Z", "open": "99", "high": "109", "low": "97",
                         "close": "104", "volume": "2.5"}
    assert points[-1]["time"] == "2026-12-13T11:55:00.000Z" and points[-1]["close"] == "219"


async def test_live_is_the_last_hour_of_minutes(client, history):
    body = (await client.get(CHART.format("bitcoin"), params={"range": "LIVE"})).json()
    assert body["resolution"] == "1m" and len(body["points"]) == 60
    assert body["points"][0]["time"] == "2026-12-13T11:00:00.000Z"
    assert body["points"][-1]["time"] == "2026-12-13T11:59:00.000Z"


async def test_week_month_year_and_all_read_hours_and_days(client, history):
    week = (await client.get(CHART.format("bitcoin"), params={"range": "7D"})).json()
    assert (week["resolution"], len(week["points"])) == ("1h", 168)
    assert week["points"][-1]["time"] == "2026-12-13T11:00:00.000Z"

    month = (await client.get(CHART.format("bitcoin"), params={"range": "1M"})).json()
    assert (month["resolution"], len(month["points"])) == ("4h", 180)
    first = month["points"][0]  # four hours: open of the first, close of the last
    assert int(first["close"]) - int(first["open"]) == 3

    year = (await client.get(CHART.format("bitcoin"), params={"range": "1Y"})).json()
    assert (year["resolution"], len(year["points"])) == ("1d", 365)
    assert year["points"][-1]["time"] == "2026-12-12T00:00:00.000Z"  # yesterday: today isn't closed

    everything = (await client.get(CHART.format("bitcoin"), params={"range": "ALL"})).json()
    assert everything["resolution"] == "14d" and len(everything["points"]) <= 366
    assert everything["to"] == "2026-12-13T00:00:00.000Z"  # up to yesterday, not to the last 14-day mark
    assert everything["points"][-1]["time"] == "2026-11-29T00:00:00.000Z"  # 14 days before it
    assert everything["points"][0]["open"] == "250"  # 2015-07-20, the first day
    assert everything["points"][0]["volume"] is not None


async def test_the_default_range_is_1d_and_unknown_things_are_refused(client, history):
    assert (await client.get(CHART.format("bitcoin"))).json()["range"] == "1D"
    assert (await client.get(CHART.format("bitcoin"), params={"range": "1d"})).status_code == 422
    missing = await client.get(CHART.format("not-a-coin"), params={"range": "1D"})
    assert missing.status_code == 404 and missing.json()["code"] == "NOT_FOUND"


async def test_a_coin_with_no_history_has_an_empty_chart_and_a_delisted_one_keeps_its_own(client, history):
    empty = (await client.get(CHART.format("solana"), params={"range": "7D"})).json()
    assert empty["points"] == []
    async with TestSessionLocal() as session:
        await session.execute(update(Coin).where(Coin.id == "bitcoin").values(is_listed=False))
        await session.commit()
    assert len((await client.get(CHART.format("bitcoin"), params={"range": "LIVE"})).json()["points"]) == 60


async def test_a_chart_is_built_once_and_served_from_redis_until_its_next_bucket(client, history, query_counter, frozen_clock):
    first = await client.get(CHART.format("bitcoin"), params={"range": "1D"})
    query_counter.reset()
    second = await client.get(CHART.format("bitcoin"), params={"range": "1D"})
    assert query_counter.count == 0  # one Redis round trip, no SQL
    assert second.content == first.content and second.headers["etag"] == first.headers["etag"]
    assert second.headers["content-encoding"] == "gzip"  # httpx asks for gzip, as OkHttp and URLSession do

    # A conditional request: nothing to send.
    plain_etag = second.headers["etag"].replace('-gzip"', '"')
    not_modified = await client.get(CHART.format("bitcoin"), params={"range": "1D"}, headers={"If-None-Match": plain_etag})
    assert not_modified.status_code == 304

    # Cache-Control: at most 60 s, and never past the next bucket.
    assert second.headers["cache-control"] == "public, max-age=60"
    frozen_clock.set("2026-12-13T12:04:50Z")
    near = await client.get(CHART.format("bitcoin"), params={"range": "1D"})
    assert near.headers["cache-control"] == "public, max-age=18"  # 12:05:08 - 12:04:50

    # The next bucket closes: rebuilt, one more point.
    frozen_clock.set("2026-12-13T12:05:09Z")
    query_counter.reset()
    later = (await client.get(CHART.format("bitcoin"), params={"range": "1D"})).json()
    assert query_counter.count > 0
    assert later["to"] == "2026-12-13T12:05:00.000Z" and len(later["points"]) == 25


async def test_a_new_generation_rebuilds_the_chart_at_once(client, history, query_counter):
    before = (await client.get(CHART.format("bitcoin"), params={"range": "LIVE"})).json()
    async with TestSessionLocal() as session:  # the worker replaced a minute with the exchange's
        await session.execute(update(MinuteCandle).where(MinuteCandle.bucket_start == floor_to(FROZEN_NOW, HOUR) - MINUTE)
                              .values(close=money(1), low=money(1)))
        await session.commit()
    query_counter.reset()
    cached = (await client.get(CHART.format("bitcoin"), params={"range": "LIVE"})).json()
    assert cached == before and query_counter.count == 0
    await bump_generations(get_redis(), {"1m": {"bitcoin"}})
    after = (await client.get(CHART.format("bitcoin"), params={"range": "LIVE"})).json()
    assert after["points"][-1]["close"] == "1"
    # Another table's generation doesn't touch it.
    await bump_generations(get_redis(), {"1h": {"bitcoin"}})
    query_counter.reset()
    await client.get(CHART.format("bitcoin"), params={"range": "LIVE"})
    assert query_counter.count == 0


async def test_a_hundred_phones_at_once_cost_one_query(client, history, query_counter):
    query_counter.reset()
    responses = await asyncio.gather(*[client.get(CHART.format("bitcoin"), params={"range": "7D"}) for _ in range(100)])
    assert {response.status_code for response in responses} == {200}
    built = [statement for statement in query_counter.statements if "date_bin" in statement]
    assert len(built) == 1


async def test_with_redis_down_charts_come_from_postgresql(client, history, redis_down):
    for _ in range(2):
        response = await client.get(CHART.format("bitcoin"), params={"range": "LIVE"})
        assert response.status_code == 200 and len(response.json()["points"]) == 60


async def test_the_7d_chart_waits_for_the_rollup_grace(client, history, frozen_clock):
    frozen_clock.set("2026-12-13T12:00:10Z")  # 12:00 closed 10 s ago: the worker rolls up at :10
    early = (await client.get(CHART.format("bitcoin"), params={"range": "7D"})).json()
    assert early["to"] == "2026-12-13T11:00:00.000Z"
    assert early["nextUpdateAt"] == "2026-12-13T12:00:20.000Z"
