"""
The worker's two jobs, against the test database and the recorded upstream
answers:
  - the catalogue from CoinGecko (app/services/catalogue_refresh.py)
  - coin_sources from Coinbase's product list (app/market/sources.py,
    app/services/sources_refresh.py)
  - the arq job functions that run them (app/worker/__init__.py)
"""

import json
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import httpx
import pytest
from sqlalchemy import select, update

import app.worker as worker
from app.integrations.coingecko import CoinGeckoClient, CoinGeckoError
from app.integrations.http import make_http_client
from app.integrations.rate_limit import SharedBucket
from app.market.sources import plan_sources
from app.models import Coin, CoinSource
from app.services.catalogue_refresh import apply_market_entry, refresh_catalogue
from app.services.market_seed import load_seed_file
from app.services.sources_refresh import refresh_sources
from tests.conftest import TestSessionLocal

FIXTURES = Path(__file__).parent / "fixtures" / "upstream"
MARKETS = (FIXTURES / "coingecko_markets.json").read_bytes()
PRODUCTS = json.loads((FIXTURES / "coinbase_products.json").read_text())


def coingecko(redis, response: httpx.Response) -> CoinGeckoClient:
    http = make_http_client("https://api.coingecko.test/api/v3", transport=httpx.MockTransport(lambda request: response))
    return CoinGeckoClient(http, SharedBucket(redis, "coingecko-test", 100))


async def coins_by_id() -> dict[str, Coin]:
    async with TestSessionLocal() as session:
        result = {}
        for coin in await session.scalars(select(Coin)):
            result[coin.id] = coin
        return result


async def sources() -> dict[tuple[str, str], CoinSource]:
    async with TestSessionLocal() as session:
        result = {}
        for row in await session.scalars(select(CoinSource)):
            result[(row.coin_id, row.venue)] = row
        return result


# --- The catalogue -------------------------------------------------------------------


async def test_the_catalogue_is_refreshed_by_id_and_a_rename_keeps_the_id(market, redis):
    before = await coins_by_id()
    assert before["render-token"].symbol == "RNDR"
    async with TestSessionLocal() as session:
        report = await refresh_catalogue(session, coingecko(redis, httpx.Response(200, content=MARKETS)))
    after = await coins_by_id()

    assert report.renamed == ["render-token: RNDR -> RENDER"]
    assert report.updated == 8 and len(report.missing) == 24  # the recording has 8 of our 32
    render = after["render-token"]
    assert (render.symbol, render.name, render.rank) == ("RENDER", "Render", 86)
    bitcoin = after["bitcoin"]
    assert bitcoin.market_cap == Decimal("939677997032")
    assert bitcoin.circulating_supply == Decimal("20124390.625")
    assert bitcoin.all_time_high == Decimal("126080")
    assert len(bitcoin.sparkline_7d) == 168
    assert bitcoin.market_data_at == datetime.fromisoformat("2026-12-14T17:52:58.000Z")
    # A coin CoinGecko didn't return keeps everything.
    assert after["ethereum"].market_cap == before["ethereum"].market_cap
    assert after["ethereum"].market_data_at is None


async def test_null_is_written_only_where_it_is_the_truth(market, redis):
    """MATIC since its migration: unranked (null rank: written), no sparkline (kept)."""
    before = await coins_by_id()
    async with TestSessionLocal() as session:
        await refresh_catalogue(session, coingecko(redis, httpx.Response(200, content=MARKETS)))
    matic = (await coins_by_id())["matic-network"]
    assert matic.rank is None  # unranked is a fact
    assert matic.name == "MATIC (migrated to POL)"
    assert matic.market_cap == Decimal("0")  # CoinGecko says 0, and it is 0
    assert matic.sparkline_7d == before["matic-network"].sparkline_7d  # an empty one keeps the last good
    assert matic.market_data_at.date().isoformat() == "2026-02-03"
    assert (await coins_by_id())["tron"].total_supply == Decimal("95088250355.17355")


def test_a_missing_or_broken_amount_keeps_the_last_good_value():
    coin = Coin(id="bitcoin", symbol="BTC", name="Bitcoin", rank=1, market_cap=Decimal("1300000000000"), volume_24h=Decimal("31000000000"))
    apply_market_entry(coin, {"symbol": "btc", "market_cap": None, "total_volume": "not a number", "ath": 126080})
    assert coin.market_cap == Decimal("1300000000000")  # null: a glitch, not "worth nothing"
    assert coin.volume_24h == Decimal("31000000000")
    assert coin.all_time_high == Decimal("126080")


async def test_a_failed_refresh_changes_nothing(market, redis):
    before = await coins_by_id()
    async with TestSessionLocal() as session:
        with pytest.raises(CoinGeckoError):
            await refresh_catalogue(session, coingecko(redis, httpx.Response(503)))
    after = await coins_by_id()
    for coin_id, coin in before.items():
        assert (after[coin_id].symbol, after[coin_id].market_cap, after[coin_id].rank) == (coin.symbol, coin.market_cap, coin.rank)


# --- Sources --------------------------------------------------------------------------


def test_26_of_the_32_coins_trade_on_coinbase_and_every_coin_has_coingecko():
    seed_symbols = []
    for coin in load_seed_file():
        seed_symbols.append((coin.id, coin.symbol))
    planned = plan_sources(seed_symbols, PRODUCTS)
    on_coinbase = {p.coin_id: p.product_id for p in planned if p.venue == "coinbase"}
    assert len(on_coinbase) == 26
    assert on_coinbase["bitcoin"] == "BTC-USD"
    for missing in ["usd-coin", "tron", "leo-token", "dai", "matic-network", "render-token"]:
        assert missing not in on_coinbase
    assert len([p for p in planned if p.venue == "coingecko"]) == 32
    # After its rename, Render's new symbol finds RENDER-USD.
    renamed = [(coin_id, "RENDER" if coin_id == "render-token" else symbol) for coin_id, symbol in seed_symbols]
    assert {p.coin_id: p.product_id for p in plan_sources(renamed, PRODUCTS) if p.venue == "coinbase"}["render-token"] == "RENDER-USD"


async def test_the_sources_refresh_follows_a_rename_and_a_delisting(market):
    async with TestSessionLocal() as session:
        first = await refresh_sources(session, PRODUCTS)
    assert (first.added, first.coinbase) == (58, 26)  # 26 Coinbase + 32 CoinGecko rows

    async with TestSessionLocal() as session:
        await session.execute(update(Coin).where(Coin.id == "render-token").values(symbol="RENDER"))
        await session.commit()
    delisted = []
    for product in PRODUCTS:
        product = dict(product)
        if product["id"] == "BTC-USD":
            product["status"] = "delisted"
        delisted.append(product)
    async with TestSessionLocal() as session:
        second = await refresh_sources(session, delisted)
    rows = await sources()
    assert rows[("render-token", "coinbase")].product_id == "RENDER-USD"
    assert ("bitcoin", "coinbase") not in rows  # delisted: Bitcoin falls back to CoinGecko
    assert ("bitcoin", "coingecko") in rows
    assert (second.added, second.removed, second.coinbase) == (1, 1, 26)


async def test_a_source_a_human_turned_off_stays_off(market):
    async with TestSessionLocal() as session:
        await refresh_sources(session, PRODUCTS)
        await session.execute(update(CoinSource).where(CoinSource.coin_id == "ethereum", CoinSource.venue == "coinbase").values(enabled=False))
        await session.commit()
    async with TestSessionLocal() as session:
        report = await refresh_sources(session, PRODUCTS)
    assert (report.added, report.changed, report.removed) == (0, 0, 0)
    assert (await sources())[("ethereum", "coinbase")].enabled is False


# --- The worker's jobs ----------------------------------------------------------------


class FakeArqRedis:
    def __init__(self):
        self.enqueued = []

    async def enqueue_job(self, name, **options):
        self.enqueued.append((name, options.get("_job_id")))


async def test_the_catalogue_job_refreshes_the_sources_at_once_after_a_rename(market, redis, monkeypatch):
    monkeypatch.setattr(worker, "SessionLocal", TestSessionLocal)
    ctx = {"coingecko": coingecko(redis, httpx.Response(200, content=MARKETS)), "redis": FakeArqRedis()}
    result = await worker.refresh_catalogue_job(ctx)
    assert "RNDR -> RENDER" in result
    assert ctx["redis"].enqueued == [("refresh_sources_job", "refresh_sources:after-rename")]

    ctx["redis"] = FakeArqRedis()
    await worker.refresh_catalogue_job(ctx)  # nothing renamed this time
    assert ctx["redis"].enqueued == []


async def test_a_failing_job_keeps_the_last_good_data_and_reports_it(market, redis, monkeypatch):
    monkeypatch.setattr(worker, "SessionLocal", TestSessionLocal)
    ctx = {"coingecko": coingecko(redis, httpx.Response(500)), "redis": FakeArqRedis()}
    assert (await worker.refresh_catalogue_job(ctx)).startswith("failed:")

    ctx = {"coinbase_http": make_http_client("https://cb.test", transport=httpx.MockTransport(lambda r: httpx.Response(502)))}
    assert (await worker.refresh_sources_job(ctx)).startswith("failed:")
    assert await sources() == {}

    ctx = {"coinbase_http": make_http_client("https://cb.test", transport=httpx.MockTransport(lambda r: httpx.Response(200, json=PRODUCTS)))}
    assert "26 coins on Coinbase" in await worker.refresh_sources_job(ctx)


def test_the_cron_schedule():
    assert worker.every_n_minutes(5) == {0, 5, 10, 15, 20, 25, 30, 35, 40, 45, 50, 55}
    assert worker.every_n_minutes(30, offset=7) == {7, 37}
