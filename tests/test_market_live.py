"""
The API's market with a live snapshot (app/services/market_view.py):
Redis first, PostgreSQL as the fallback, documents built once per batch,
and the market's state in /ready.
"""

from datetime import timedelta
from decimal import Decimal

from sqlalchemy import update

import app.services.market_view as market_view_module
from app.core.config import settings
from app.core.redis_client import close_redis, get_redis
from app.market.snapshot import HEARTBEAT_KEY, epoch_ms, write_batch
from app.market.state import LiveQuote
from app.models import Coin
from tests.conftest import API, FROZEN_NOW, TestSessionLocal

LATER = FROZEN_NOW + timedelta(seconds=2)


def live(coin_id: str, price: str, change: float = 3.1) -> LiveQuote:
    return LiveQuote(coin_id, Decimal(price), change, "simulated", LATER, LATER)


async def publish(redis, *quotes: LiveQuote, seq_floor: int = 1):
    return await write_batch(redis, term=1, seq_floor=seq_floor, now=LATER, quotes=list(quotes))


def coin_in(body: dict, coin_id: str) -> dict:
    for coin in body["coins"]:
        if coin["id"] == coin_id:
            return coin
    raise AssertionError(coin_id)


async def test_live_prices_come_from_the_snapshot_and_the_rest_from_postgresql(client, market, redis):
    await publish(redis, live("bitcoin", "68000.25"))
    body = (await client.get(f"{API}/market/coins")).json()
    assert coin_in(body, "bitcoin")["quote"] == {
        "price": "68000.25",
        "change24hPct": 3.1,
        "source": "simulated",
        "updatedAt": "2026-12-13T12:00:32.000Z",
        "stale": False,
    }
    assert coin_in(body, "ethereum")["quote"]["source"] == "seed"  # not in the snapshot yet
    one = (await client.get(f"{API}/market/coins/bitcoin")).json()
    assert one["coin"]["quote"]["price"] == "68000.25"


async def test_the_quotes_snapshot_with_its_seq(client, market, redis):
    before = (await client.get(f"{API}/market/quotes")).json()
    assert before["seq"] == 0  # no ingester yet: the seed's prices from PostgreSQL
    assert len(before["quotes"]) == 32
    assert before["quotes"][0] == {
        "coinId": "bitcoin",
        "price": "67240.5",
        "change24hPct": 2.41,
        "source": "seed",
        "updatedAt": "2026-12-13T12:00:30.000Z",
        "stale": False,
    }

    await publish(redis, live("tether", "1.0004"), seq_floor=7)
    response = await client.get(f"{API}/market/quotes")
    after = response.json()
    assert after["seq"] == 7
    assert [quote["coinId"] for quote in after["quotes"][:3]] == ["bitcoin", "ethereum", "tether"]  # by rank
    assert after["quotes"][2]["price"] == "1.0004"
    assert response.headers["Cache-Control"] == "public, max-age=1"
    assert response.headers["ETag"].startswith('"mq-')


async def test_delisted_coins_are_not_in_the_quotes(client, market, redis):
    async with TestSessionLocal() as session:
        await session.execute(update(Coin).where(Coin.id == "tether").values(is_listed=False))
        await session.commit()
    await publish(redis, live("tether", "1.0004"))
    body = (await client.get(f"{API}/market/quotes")).json()
    assert "tether" not in [quote["coinId"] for quote in body["quotes"]]


async def test_with_redis_down_the_market_is_served_from_postgresql(client, market, redis_down):
    response = await client.get(f"{API}/market/coins")
    assert response.status_code == 200
    assert coin_in(response.json(), "bitcoin")["quote"]["price"] == "67240.5"
    quotes = await client.get(f"{API}/market/quotes")
    assert quotes.status_code == 200
    ready = await client.get("/ready")
    assert ready.status_code == 200  # a cache being down is not a reason to leave the load balancer
    assert ready.json() == {"status": "ready", "postgres": "ok", "redis": "unavailable", "market": "unknown"}
    assert (await client.get("/health")).json()["redis"] == "unavailable"


async def test_after_a_redis_failure_it_is_not_asked_again_for_a_moment(client, market, redis_down, monkeypatch):
    """A Redis that hangs would otherwise cost every request its timeout."""
    await client.get(f"{API}/market/coins")
    # Redis comes back with a snapshot...
    await close_redis()
    monkeypatch.setattr(settings, "redis_url", "redis://localhost:6379/3")
    await publish(get_redis(), live("bitcoin", "69000"))
    # ...but within REDIS_RETRY_SECONDS the API still serves PostgreSQL's price,
    body = (await client.get(f"{API}/market/coins")).json()
    assert coin_in(body, "bitcoin")["quote"]["price"] == "67240.5"
    # and asks again after it.
    monkeypatch.setattr(market_view_module, "REDIS_RETRY_SECONDS", 0)
    market_view_module.market_view._redis_retry_at = 0
    body = (await client.get(f"{API}/market/coins")).json()
    assert coin_in(body, "bitcoin")["quote"]["price"] == "69000"


async def test_the_list_is_built_once_per_batch_and_a_304_costs_no_sql(client, market, redis, query_counter, monkeypatch):
    monkeypatch.setattr(settings, "catalogue_cache_seconds", 60)
    await publish(redis, live("bitcoin", "68000"))
    first = await client.get(f"{API}/market/coins")
    assert query_counter.count == 1  # the catalogue

    query_counter.reset()
    again = await client.get(f"{API}/market/coins")
    not_modified = await client.get(f"{API}/market/coins", headers={"If-None-Match": first.headers["ETag"]})
    assert query_counter.count == 0
    assert again.content == first.content
    assert not_modified.status_code == 304

    # A new batch: new bytes and a new ETag, still without touching PostgreSQL.
    await publish(redis, live("bitcoin", "68100"), seq_floor=2)
    moved = await client.get(f"{API}/market/coins", headers={"If-None-Match": first.headers["ETag"]})
    assert moved.status_code == 200
    assert moved.headers["ETag"] != first.headers["ETag"]
    assert coin_in(moved.json(), "bitcoin")["quote"]["price"] == "68100"
    assert query_counter.count == 0


async def test_the_same_document_object_is_reused_until_something_changes(client, market, redis, monkeypatch):
    monkeypatch.setattr(settings, "catalogue_cache_seconds", 60)
    view = market_view_module.market_view
    await publish(redis, live("bitcoin", "68000"))
    async with TestSessionLocal() as session:
        first = await view.coins_document(session)
        second = await view.coins_document(session)
        assert first is second
        await publish(redis, live("bitcoin", "68000.5"), seq_floor=2)
        third = await view.coins_document(session)
        assert third is not first
        assert third.key[1] == 2


async def test_ready_reports_the_market_as_live_or_stale(client, redis, frozen_clock):
    await redis.set(HEARTBEAT_KEY, epoch_ms(FROZEN_NOW - timedelta(seconds=1)))
    assert (await client.get("/ready")).json()["market"] == "live"
    await redis.set(HEARTBEAT_KEY, epoch_ms(FROZEN_NOW - timedelta(seconds=settings.market_live_seconds + 1)))
    response = await client.get("/ready")
    assert response.status_code == 200  # no leader is a problem for people, not a reason to stop serving
    assert response.json()["market"] == "stale"


async def test_a_phone_that_takes_gzip_gets_the_gzip_bytes_built_once(client, market, redis):
    await publish(redis, live("bitcoin", "68000"))
    plain = await client.get(f"{API}/market/coins", headers={"Accept-Encoding": "identity"})
    zipped = await client.get(f"{API}/market/coins", headers={"Accept-Encoding": "gzip"})
    assert "Content-Encoding" not in plain.headers
    assert zipped.headers["Content-Encoding"] == "gzip"
    assert zipped.json() == plain.json()  # httpx unzips, as OkHttp and URLSession do
    assert int(zipped.headers["Content-Length"]) < int(plain.headers["Content-Length"]) / 3
    assert zipped.headers["ETag"] == plain.headers["ETag"][:-1] + '-gzip"'
    for response in [plain, zipped]:
        assert response.headers["Vary"] == "Accept-Encoding"


async def test_either_representations_etag_gets_a_304(client, market):
    plain = await client.get(f"{API}/market/quotes", headers={"Accept-Encoding": "identity"})
    zipped = await client.get(f"{API}/market/quotes", headers={"Accept-Encoding": "gzip"})
    for etag in [plain.headers["ETag"], zipped.headers["ETag"]]:
        for encoding in ["gzip", "identity"]:
            again = await client.get(f"{API}/market/quotes", headers={"If-None-Match": etag, "Accept-Encoding": encoding})
            assert again.status_code == 304


async def test_gzip_refused_with_q_0_is_not_sent(client, market):
    response = await client.get(f"{API}/market/coins", headers={"Accept-Encoding": "gzip;q=0, identity"})
    assert "Content-Encoding" not in response.headers


# --- Phase 3: stale quotes ------------------------------------------------------------


def aged(coin_id: str, source: str, seconds_old: float) -> LiveQuote:
    moment = FROZEN_NOW - timedelta(seconds=seconds_old)
    return LiveQuote(coin_id, Decimal("1.5"), 0.5, source, moment, moment)


async def test_a_quote_is_stale_by_its_sources_own_limit(client, market, redis):
    await publish(
        redis,
        aged("bitcoin", "coinbase", 59),  # live trades: 60 s
        aged("ethereum", "coinbase", 61),
        aged("tron", "coingecko", 120),  # polled: 180 s
        aged("leo-token", "coingecko", 181),
    )
    quotes = {}
    for quote in (await client.get(f"{API}/market/quotes")).json()["quotes"]:
        quotes[quote["coinId"]] = quote["stale"]
    assert (quotes["bitcoin"], quotes["ethereum"], quotes["tron"], quotes["leo-token"]) == (False, True, False, True)
    one = (await client.get(f"{API}/market/coins/ethereum")).json()
    assert one["coin"]["quote"]["stale"] is True


async def test_a_cached_document_turns_stale_with_time_alone(client, market, redis, frozen_clock, monkeypatch):
    """No new batch at all, the clock moves past Bitcoin's 60 s: the list must say so."""
    # The tests re-read the catalogue on every request (a new document every
    # time); here the catalogue stays cached, so only the TIME can rebuild it.
    monkeypatch.setattr(settings, "catalogue_cache_seconds", 300)
    await publish(redis, aged("bitcoin", "coinbase", 50))
    first = await client.get(f"{API}/market/coins")
    assert coin_in(first.json(), "bitcoin")["quote"]["stale"] is False
    frozen_clock.set("2026-12-13T12:00:39Z")  # 59 s old: the cached bytes are still right
    assert (await client.get(f"{API}/market/coins")).headers["ETag"] == first.headers["ETag"]
    frozen_clock.set("2026-12-13T12:00:41Z")  # 61 s old
    later = await client.get(f"{API}/market/coins", headers={"If-None-Match": first.headers["ETag"]})
    assert later.status_code == 200  # the phone's copy says "live": it is not current any more
    assert coin_in(later.json(), "bitcoin")["quote"]["stale"] is True
