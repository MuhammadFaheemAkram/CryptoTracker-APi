"""
THE CONTRACT WITH THE APPS (docs/API_CONTRACT.md).

tests/fixtures/contract/ holds JSON bodies the Android and iOS apps will copy
into their own tests in 7A and decode:

    market_coins_v1.json       exactly what GET /v1/market/coins sends today
    market_coin_v1.json        exactly what GET /v1/market/coins/bitcoin sends
    market_quotes_v1.json      GET /v1/market/quotes (Phase 2): two coins live
                               from the ingester's snapshot, the rest saved
    market_chart_v1.json       GET /v1/market/coins/bitcoin/chart?range=LIVE (Phase 5):
                               three minutes, one without a volume
    me_watchlist_v1.json       POST /v1/me/watchlist/import (Phase 6A): the list in order,
                               with what was imported and what was skipped
    me_settings_v1.json        GET /v1/me/settings after a change (Phase 6A)
    fx_v1.json                 GET /v1/fx (Phase 6A): Friday's rates on a Sunday
    portfolio_transaction_v1.json   POST /v1/me/portfolio/transactions (Phase 6B): a euro sale
    portfolio_v1.json          GET /v1/me/portfolio?currency=EUR (Phase 6B): an open position
                               with a sale behind it, a closed one, an airdrop
    portfolio_history_v1.json  GET /v1/me/portfolio/history?range=7D (Phase 6B), the last day
    error_not_found_v1.json    the one error shape (requestId fixed for the file)
    market_coins_future.json   hand-written: a LATER server, with fields the
                               apps don't know yet and every nullable field
                               null. The apps must decode it without failing.

The tests below make the server's real output equal to the v1 files. So a
change to the wire can't happen by accident: the test fails, and whoever
changed it either fixes the code or regenerates the files ON PURPOSE (and the
diff shows the apps' developers exactly what moved):

    UPDATE_CONTRACT=1 .venv/bin/python -m pytest tests/test_contract.py
"""

import json
import os
import uuid
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

from app.market.snapshot import write_batch
from app.market.state import LiveQuote
from app.market.candles import HOUR, floor_to
from app.models import FxRate, HourCandle, MinuteCandle
from app.schemas import MarketChartResponse, MarketCoinsResponse, MarketQuotesResponse
from tests.conftest import API, FROZEN_NOW, TestSessionLocal

CONTRACT_DIR = Path(__file__).resolve().parent / "fixtures" / "contract"
UPDATING = os.environ.get("UPDATE_CONTRACT") == "1"


def read_fixture(name: str) -> dict:
    with open(CONTRACT_DIR / name, encoding="utf-8") as file:
        return json.load(file)


def check_against_fixture(name: str, body: dict) -> None:
    if UPDATING:
        with open(CONTRACT_DIR / name, "w", encoding="utf-8") as file:
            json.dump(body, file, indent=2, ensure_ascii=False)
            file.write("\n")
    assert body == read_fixture(name), f"The wire changed: see the docstring of {__name__} to update {name} on purpose."


async def test_the_coin_list_is_exactly_the_v1_fixture(client, market):
    response = await client.get(f"{API}/market/coins")
    check_against_fixture("market_coins_v1.json", response.json())


async def test_one_coin_is_exactly_the_v1_fixture(client, market):
    response = await client.get(f"{API}/market/coins/bitcoin")
    check_against_fixture("market_coin_v1.json", response.json())


async def test_the_quotes_snapshot_is_exactly_the_v1_fixture(client, market, redis):
    later = FROZEN_NOW + timedelta(milliseconds=1250)
    moved = [
        LiveQuote("bitcoin", Decimal("67301.42"), 2.5, "simulated", later, later),
        LiveQuote("shiba-inu", Decimal("0.00002404562"), -0.23, "simulated", later, later),
    ]
    await write_batch(redis, term=1, seq_floor=1042, now=later, quotes=moved)
    response = await client.get(f"{API}/market/quotes")
    check_against_fixture("market_quotes_v1.json", response.json())
    MarketQuotesResponse.model_validate(response.json())  # and it matches the documented schema


async def test_a_chart_is_exactly_the_v1_fixture(client, market):
    start = FROZEN_NOW.replace(second=0, microsecond=0) - timedelta(minutes=3)
    async with TestSessionLocal() as session:
        for index, (open_, high, low, close, volume) in enumerate([
            ("67210.5", "67250", "67190.25", "67240.5", "3.21754"),
            ("67240.5", "67301.42", "67233", "67290", "1.5"),
            ("67290", "67295.01", "67180", "67182.75", None),
        ]):
            bucket = start + timedelta(minutes=index)
            session.add(MinuteCandle(coin_id="bitcoin", bucket_start=bucket, open=Decimal(open_), high=Decimal(high),
                                     low=Decimal(low), close=Decimal(close),
                                     volume=None if volume is None else Decimal(volume), open_at=bucket, close_at=bucket))
        await session.commit()
    response = await client.get(f"{API}/market/coins/bitcoin/chart", params={"range": "LIVE"})
    check_against_fixture("market_chart_v1.json", response.json())
    MarketChartResponse.model_validate(response.json())


async def test_the_watchlist_import_is_exactly_the_v1_fixture(user_client, market):
    await user_client.put(f"{API}/me/watchlist/bitcoin")
    response = await user_client.post(f"{API}/me/watchlist/import", json={"items": [
        {"coinId": "ethereum", "addedAt": "2026-11-02T09:15:00Z"},
        {"coinId": "bitcoin"},
        {"coinId": "old-coin-id"},
    ]})
    check_against_fixture("me_watchlist_v1.json", response.json())


async def test_settings_are_exactly_the_v1_fixture(user_client):
    response = await user_client.patch(f"{API}/me/settings", json={"currency": "EUR"})
    check_against_fixture("me_settings_v1.json", response.json())


async def test_fx_rates_are_exactly_the_v1_fixture(client):
    async with TestSessionLocal() as session:
        session.add_all([
            FxRate(quote="EUR", day=date(2026, 12, 11), rate=Decimal("0.92421")),
            FxRate(quote="GBP", day=date(2026, 12, 11), rate=Decimal("0.77177")),
            FxRate(quote="JPY", day=date(2026, 12, 11), rate=Decimal("161.2")),
        ])
        await session.commit()
    response = await client.get(f"{API}/fx")
    check_against_fixture("fx_v1.json", response.json())


async def add_contract_ledger(user_client) -> dict:
    """Euro rates, a dollar buy, a euro sale, a closed solana trade, and an airdrop (no cost basis)."""
    async with TestSessionLocal() as session:
        session.add_all([
            FxRate(quote="EUR", day=date(2026, 11, 30), rate=Decimal("0.9")),
            FxRate(quote="EUR", day=date(2026, 12, 11), rate=Decimal("0.92421")),
        ])
        await session.commit()
    ledger = [
        ("00000000-0000-4000-8000-000000000001", "bitcoin", "BUY", "0.75", "40000", "12.5", "USD", "2026-12-01T09:30:00Z"),
        ("00000000-0000-4000-8000-000000000002", "solana", "BUY", "10", "100", "0", "USD", "2026-12-02T10:00:00Z"),
        ("00000000-0000-4000-8000-000000000003", "solana", "SELL", "10", "120", "1", "USD", "2026-12-03T10:00:00Z"),
        ("00000000-0000-4000-8000-000000000004", "dogecoin", "TRANSFER_IN", "1000", "0", "0", "USD", "2026-12-04T10:00:00Z"),
    ]
    for transaction_id, coin, kind, amount, price, fee, currency, at in ledger:
        response = await user_client.post(f"{API}/me/portfolio/transactions", json={
            "id": transaction_id, "coinId": coin, "type": kind, "amount": amount, "price": price, "fee": fee,
            "currency": currency, "executedAt": at,
        })
        assert response.status_code == 201, response.text
    sale = await user_client.post(f"{API}/me/portfolio/transactions", json={
        "id": "00000000-0000-4000-8000-000000000005", "coinId": "bitcoin", "type": "SELL", "amount": "0.25",
        "price": "45000", "fee": "5", "currency": "EUR", "executedAt": "2026-12-11T15:45:00+01:00",
        "note": "Took some profit",
    })
    assert sale.status_code == 201, sale.text
    return sale.json()


async def test_a_transaction_is_exactly_the_v1_fixture(user_client, market):
    check_against_fixture("portfolio_transaction_v1.json", await add_contract_ledger(user_client))


async def test_the_portfolio_is_exactly_the_v1_fixture(user_client, market):
    await add_contract_ledger(user_client)
    response = await user_client.get(f"{API}/me/portfolio", params={"currency": "EUR"})
    check_against_fixture("portfolio_v1.json", response.json())


async def test_the_portfolio_history_is_exactly_the_v1_fixture(user_client, market):
    async with TestSessionLocal() as session:
        this_hour = floor_to(FROZEN_NOW, HOUR)
        for index in range(1, 8 * 24 + 1):
            close = Decimal(44000 + index * 10)
            session.add(HourCandle(coin_id="bitcoin", bucket_start=this_hour - index * HOUR, open=close, high=close,
                                   low=close, close=close, volume=None))
        await session.commit()
    response = await user_client.post(f"{API}/me/portfolio/transactions", json={
        "id": str(uuid.UUID(int=6)), "coinId": "bitcoin", "type": "BUY", "amount": "0.5", "price": "44000",
        "currency": "USD", "executedAt": datetime(2026, 12, 12, 10, 30, tzinfo=UTC).isoformat(),
    })
    assert response.status_code == 201
    response = await user_client.get(f"{API}/me/portfolio/history", params={"range": "7D", "currency": "USD"})
    check_against_fixture("portfolio_history_v1.json", response.json())


async def add_contract_alerts(user_client) -> None:
    """One alert of each kind; the euro one has fired once (a fixed notification id)."""
    from app.core import clock
    from app.domain.alert_book import Firing
    from app.domain.alert_messages import alert_message
    from app.ingester.alert_store import FireRequest, fire, load_alerts
    from tests.test_alerts import PlainConnection

    bodies = [
        {"id": "00000000-0000-4000-a000-000000000001", "coinId": "bitcoin", "kind": "PRICE_ABOVE",
         "price": "65000", "currency": "EUR"},
        {"id": "00000000-0000-4000-a000-000000000002", "coinId": "ethereum", "kind": "PRICE_BELOW",
         "price": "3000.5", "currency": "USD", "repeat": True},
        {"id": "00000000-0000-4000-a000-000000000003", "coinId": "solana", "kind": "CHANGE_UP", "percent": 10},
        {"id": "00000000-0000-4000-a000-000000000004", "coinId": "dogecoin", "kind": "CHANGE_DOWN", "percent": 7.5},
    ]
    for body in bodies:
        response = await user_client.post(f"{API}/me/alerts", json=body)
        assert response.status_code == 201, response.text
    paused = await user_client.patch(f"{API}/me/alerts/00000000-0000-4000-a000-000000000004", json={"status": "PAUSED"})
    assert paused.status_code == 200
    runner = PlainConnection()
    for watched in await load_alerts(runner):
        if watched.coin_id == "bitcoin":
            value = Decimal("65120.4")
            title, text, data = alert_message(Firing(watched, value), Decimal("70459.75"), 3.12)
            request = FireRequest(watched, value, uuid.UUID(int=99), title, text, data, FROZEN_NOW)
            assert len(await fire(runner, [request], clock.utc_now())) == 1


async def test_the_alerts_are_exactly_the_v1_fixture(user_client, market):
    await add_contract_alerts(user_client)
    response = await user_client.get(f"{API}/me/alerts")
    check_against_fixture("alerts_v1.json", response.json())


async def test_the_notifications_are_exactly_the_v1_fixture(user_client, market):
    await add_contract_alerts(user_client)
    response = await user_client.get(f"{API}/me/notifications")
    check_against_fixture("notifications_v1.json", response.json())


async def test_the_error_shape_is_the_v1_fixture(client, market):
    response = await client.get(f"{API}/market/coins/bitcoin2", headers={"X-Request-ID": "contract-example"})
    check_against_fixture("error_not_found_v1.json", response.json())


def test_the_future_fixture_is_a_superset_a_tolerant_client_can_read():
    """
    Our own response model is a tolerant reader too (Pydantic ignores unknown
    fields by default): if IT can't read the future file, the file is wrong,
    not the apps.
    """
    future = read_fixture("market_coins_future.json")
    parsed = MarketCoinsResponse.model_validate(future)
    assert len(parsed.coins) == 2
    assert parsed.coins[1].quote is None
    assert parsed.coins[1].total_supply is None
    assert parsed.coins[1].rank is None
    # ...and it really does contain fields v1 clients have never seen.
    assert "marketStatus" in future
    assert "logoUrl" in future["coins"][0]
    assert "exchangeTime" in future["coins"][0]["quote"]
