"""
CoinGecko's client (app/integrations/coingecko.py), the budget shared in Redis
(app/integrations/rate_limit.py), the poller (app/market/polling_feed.py) and
CombinedFeed (app/market/combined_feed.py). No internet: CoinGecko answers
with its recorded responses through httpx.MockTransport.
"""

import asyncio
import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import httpx
import pytest

from app.integrations.coingecko import CoinGeckoClient, CoinGeckoError, RateLimited, retry_after_seconds
from app.integrations.http import make_http_client
from app.integrations.rate_limit import SharedBucket
from app.market.combined_feed import CombinedFeed
from app.market.polling_feed import PollingFeed, tick_from_simple_price
from app.market.ticks import Tick

FIXTURES = Path(__file__).parent / "fixtures" / "upstream"
SIMPLE_PRICE = (FIXTURES / "coingecko_simple_price.json").read_bytes()


class Recorder:
    """A fake CoinGecko: answers with the given responses in turn, keeps every request."""

    def __init__(self, *responses: httpx.Response):
        self.responses = list(responses)
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if len(self.responses) > 1:
            return self.responses.pop(0)
        return self.responses[0]


def client_for(recorder: Recorder, redis, per_minute: int = 10, api_key: str | None = None) -> CoinGeckoClient:
    http = make_http_client("https://api.coingecko.test/api/v3", transport=httpx.MockTransport(recorder))
    return CoinGeckoClient(http, SharedBucket(redis, "coingecko-test", per_minute), api_key)


# --- The client ----------------------------------------------------------------------


async def test_prices_are_exact_decimals_never_floats_and_the_key_goes_in_a_header(redis):
    recorder = Recorder(httpx.Response(200, content=SIMPLE_PRICE))
    client = client_for(recorder, redis, api_key="CG-test-key")
    prices = await client.simple_prices(["bitcoin", "shiba-inu"])
    # The text was "3.2101353321472154e-06": as a Decimal, every digit is the text's.
    assert prices["shiba-inu"]["usd"] == Decimal("3.2101353321472154e-06")
    assert isinstance(prices["bitcoin"]["usd"], Decimal)
    request = recorder.requests[0]
    assert request.headers["x-cg-demo-api-key"] == "CG-test-key"
    assert "CG-test-key" not in str(request.url)  # never in a URL: URLs end up in logs
    assert request.url.params["ids"] == "bitcoin,shiba-inu"
    assert request.headers["User-Agent"].startswith("cryptotracker-api/")


async def test_a_429_blocks_every_process_for_retry_after(redis):
    recorder = Recorder(httpx.Response(429, headers={"Retry-After": "30"}))
    worker = client_for(recorder, redis)
    with pytest.raises(RateLimited) as refused:
        await worker.simple_prices(["bitcoin"])
    assert refused.value.retry_after == 30
    # Another process (another client, same Redis): refused WITHOUT calling.
    ingester = client_for(recorder, redis)
    with pytest.raises(RateLimited):
        await ingester.simple_prices(["bitcoin"])
    assert len(recorder.requests) == 1


async def test_the_budget_is_shared_by_every_process(redis):
    recorder = Recorder(httpx.Response(200, content=SIMPLE_PRICE))
    first = client_for(recorder, redis, per_minute=3)
    second = client_for(recorder, redis, per_minute=3)
    await first.simple_prices(["bitcoin"])
    await second.simple_prices(["bitcoin"])
    await first.simple_prices(["bitcoin"])
    with pytest.raises(RateLimited) as spent:
        await second.simple_prices(["bitcoin"])
    assert 15 <= spent.value.retry_after <= 21  # one token every 20 s
    assert len(recorder.requests) == 3


async def test_upstream_errors_and_bad_bodies_are_coingecko_errors(redis):
    for response in [httpx.Response(503), httpx.Response(401, json={"status": {"error_code": 10002}}), httpx.Response(200, content=b"<html>")]:
        client = client_for(Recorder(response), redis, per_minute=100)
        with pytest.raises(CoinGeckoError):
            await client.simple_prices(["bitcoin"])

    def broken(request):
        raise httpx.ConnectError("no route")

    client = CoinGeckoClient(make_http_client("https://x.test", transport=httpx.MockTransport(broken)), SharedBucket(redis, "cg2", 100))
    with pytest.raises(CoinGeckoError):
        await client.simple_prices(["bitcoin"])


def test_retry_after_is_seconds_or_a_date_and_60_s_otherwise():
    now = datetime(2026, 12, 14, 18, 0, 0, tzinfo=UTC)
    assert retry_after_seconds("45", now) == 45
    assert retry_after_seconds("Mon, 14 Dec 2026 18:02:00 GMT", now) == 120
    assert retry_after_seconds(None, now) == 60
    assert retry_after_seconds("soon", now) == 60


async def test_the_bucket_fails_open_when_redis_is_down(redis_down):
    from app.core.redis_client import get_redis

    bucket = SharedBucket(get_redis(), "coingecko", 1)
    assert await bucket.take() == 0
    assert await bucket.take() == 0  # Redis gone: the market must not stop because of a guard


# --- The poller ----------------------------------------------------------------------


def test_a_simple_price_entry_becomes_a_tick_with_coingeckos_time():
    entry = json.loads(SIMPLE_PRICE, parse_float=Decimal)["bitcoin"]
    tick = tick_from_simple_price("bitcoin", entry)
    assert tick.price == Decimal("46683.517")  # 8 significant digits of "46683.51691517844"
    assert tick.exchange_time == datetime.fromtimestamp(1797270833, UTC)  # when CoinGecko computed it
    assert tick.source == "coingecko"
    # open = price / (1 + change/100), so the state computes the same -2.52 %
    assert round(float(tick.price / tick.open_24h - 1) * 100, 2) == -2.52
    shib = tick_from_simple_price("shiba-inu", json.loads(SIMPLE_PRICE, parse_float=Decimal)["shiba-inu"])
    assert shib.price == Decimal("0.0000032101353")


def test_a_coin_coingecko_stopped_updating_keeps_its_old_time():
    """MATIC: last updated 2026-02-03, no 24 h change. It must look stale, not live."""
    entry = json.loads(SIMPLE_PRICE, parse_float=Decimal)["matic-network"]
    tick = tick_from_simple_price("matic-network", entry)
    assert tick.exchange_time.date().isoformat() == "2026-02-03"
    assert tick.open_24h is None


async def test_the_poller_asks_once_for_every_coin_and_survives_a_failure(redis):
    recorder = Recorder(httpx.Response(200, content=SIMPLE_PRICE), httpx.Response(503), httpx.Response(200, content=SIMPLE_PRICE))
    client = client_for(recorder, redis, per_minute=100)
    feed = PollingFeed(["bitcoin", "tron", "leo-token", "not-a-coin"], client.simple_prices, interval_seconds=60)
    first = await feed.poll_once()
    assert [t.coin_id for t in first] == ["bitcoin", "tron", "leo-token"]  # an unknown id is simply absent
    assert await feed.poll_once() == []  # 503: skipped, logged once
    assert len(await feed.poll_once()) == 3
    assert (feed.polls, feed.failures, len(recorder.requests)) == (2, 1, 3)


async def test_the_poller_keeps_a_fixed_schedule(redis):
    client = client_for(Recorder(httpx.Response(200, content=SIMPLE_PRICE)), redis, per_minute=500)
    feed = PollingFeed(["bitcoin"], client.simple_prices, interval_seconds=0.05)
    loop = asyncio.get_running_loop()
    started = loop.time()
    stream = feed.ticks()
    for _ in range(5):
        await anext(stream)
    await stream.aclose()
    assert 0.18 <= loop.time() - started < 0.4  # polls at 0, 50, 100, 150, 200 ms


# --- CombinedFeed --------------------------------------------------------------------


class ListFeed:
    def __init__(self, name: str, ticks: list[Tick], delay: float = 0.0, then_fail: bool = False):
        self.name = name
        self._ticks = ticks
        self._delay = delay
        self._then_fail = then_fail

    async def ticks(self) -> AsyncIterator[Tick]:
        for tick in self._ticks:
            await asyncio.sleep(self._delay)
            yield tick
        if self._then_fail:
            raise ZeroDivisionError("a bug in a feed")
        await asyncio.Event().wait()


def make_tick(coin_id: str, seconds: int) -> Tick:
    return Tick(coin_id, Decimal("1"), datetime(2026, 12, 14, tzinfo=UTC) + timedelta(seconds=seconds), "test")


async def test_combined_feed_merges_every_feed():
    combined = CombinedFeed([ListFeed("a", [make_tick("bitcoin", 1), make_tick("bitcoin", 2)], 0.01), ListFeed("b", [make_tick("tron", 1)], 0.005)])
    assert combined.name == "a+b"
    stream = combined.ticks()
    got = []
    for _ in range(3):
        got.append((await anext(stream)).coin_id)
    await stream.aclose()
    assert sorted(got) == ["bitcoin", "bitcoin", "tron"]


async def test_a_crashing_feed_stops_the_combined_feed_loudly():
    combined = CombinedFeed([ListFeed("ok", []), ListFeed("buggy", [make_tick("tron", 1)], then_fail=True)])
    stream = combined.ticks()
    assert (await anext(stream)).coin_id == "tron"
    # A time limit: if the crash were swallowed, nothing would ever arrive and
    # this test would wait forever instead of failing.
    async with asyncio.timeout(2):
        with pytest.raises(ZeroDivisionError):
            await anext(stream)
