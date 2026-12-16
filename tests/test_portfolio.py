"""
Phase 6B, the portfolio over HTTP (app/services/portfolio_service.py,
app/services/portfolio_history.py): idempotent creates, the balance rule at
every moment, the race two phones can't win, currencies with each day's
rate, provisional rates made final, the import of the phone's holdings,
pages, privacy, and the value history with its cache.
"""

import asyncio
import uuid
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

import pytest
from sqlalchemy import func, select

from app.core.config import settings
from app.market.candles import HOUR, floor_to
from app.models import Coin, FxRate, HourCandle, Portfolio, PortfolioTransaction, User
from app.services import portfolio_service
from app.services.portfolio_service import refix_provisional_rates
from tests.conftest import API, FROZEN_NOW, TestSessionLocal, bearer, create_user, login, make_client

PORTFOLIO = f"{API}/me/portfolio"
TRANSACTIONS = f"{PORTFOLIO}/transactions"
D = Decimal

# FROZEN_NOW is Sunday 2026-12-13 12:00:30 UTC.
FRIDAY = date(2026, 12, 11)
THURSDAY = date(2026, 12, 10)


def tx(kind: str = "BUY", amount: str = "1", price: str = "40000", coin: str = "bitcoin", currency: str = "USD",
       at: datetime | None = None, fee: str = "0", **extra) -> dict:
    body = {
        "id": str(uuid.uuid4()), "coinId": coin, "type": kind, "amount": amount, "price": price, "fee": fee,
        "currency": currency, "executedAt": (at or FROZEN_NOW - timedelta(days=3)).isoformat(),
    }
    body.update(extra)
    return body


async def post(client, body: dict, expected: int = 201) -> dict:
    response = await client.post(TRANSACTIONS, json=body)
    assert response.status_code == expected, response.text
    return response.json()


async def add_rates(rates: dict[date, dict[str, str]]) -> None:
    async with TestSessionLocal() as session:
        for day, by_quote in rates.items():
            for quote, rate in by_quote.items():
                session.add(FxRate(quote=quote, day=day, rate=D(rate)))
        await session.commit()


async def bitcoin_price(client) -> Decimal:
    return D((await client.get(f"{API}/market/coins/bitcoin")).json()["coin"]["quote"]["price"])


def position(body: dict, coin: str) -> dict:
    for item in body["positions"]:
        if item["coinId"] == coin:
            return item
    raise AssertionError(f"no {coin} position")


# ------------------------------------------------------------------ creating


async def test_the_portfolio_needs_an_account(client, market):
    assert (await client.get(PORTFOLIO)).status_code == 401
    assert (await client.post(TRANSACTIONS, json=tx())).status_code == 401


async def test_an_empty_portfolio(user_client, market):
    body = (await user_client.get(PORTFOLIO)).json()
    assert body["positions"] == [] and body["value"] == "0" and body["currency"] == "USD" and body["complete"] is True


async def test_a_retried_create_returns_the_same_transaction_and_stores_nothing_new(user_client, market):
    body = tx(note="first buy")
    created = await post(user_client, body)
    assert created["amount"] == "1" and created["usdRate"] == "1" and created["note"] == "first buy"
    again = await post(user_client, body, expected=200)
    assert again == created
    other = dict(body, amount="2")
    response = await user_client.post(TRANSACTIONS, json=other)
    assert response.status_code == 409 and response.json()["code"] == "TRANSACTION_ID_TAKEN"
    async with TestSessionLocal() as session:
        assert await session.scalar(select(func.count()).select_from(PortfolioTransaction)) == 1


@pytest.mark.parametrize("change, field", [
    ({"amount": 1}, "amount"),                       # a JSON number: precision lost on the way
    ({"amount": "0"}, "body"),                       # a transaction of nothing
    ({"amount": "-1"}, "amount"),
    ({"price": "1e5"}, "price"),
    ({"executedAt": "2026-12-10T10:00:00"}, "executedAt"),  # no zone: whose 10:00?
    ({"type": "SWAP"}, "type"),
    ({"currency": "CHF"}, "currency"),
    ({"usdRate": "1"}, "usdRate"),                   # the server sets it
    ({"note": "x" * 501}, "note"),
])
async def test_invalid_transactions(user_client, market, change, field):
    response = await user_client.post(TRANSACTIONS, json=tx(**change))
    assert response.status_code == 422, response.text
    assert response.json()["code"] == "VALIDATION_ERROR"


async def test_times_and_coins_the_ledger_refuses(user_client, market):
    future = await user_client.post(TRANSACTIONS, json=tx(at=FROZEN_NOW + timedelta(hours=1)))
    assert future.status_code == 422 and "future" in future.json()["detail"]
    # A phone clock a minute fast is fine.
    await post(user_client, tx(at=FROZEN_NOW + timedelta(minutes=1)))
    ancient = await user_client.post(TRANSACTIONS, json=tx(at=datetime(2010, 6, 30, tzinfo=UTC)))
    assert ancient.status_code == 422
    unknown = await user_client.post(TRANSACTIONS, json=tx(coin="bitcoin2"))
    assert unknown.status_code == 404


# ------------------------------------------------------------------ the balance rule


async def test_selling_more_than_you_hold_is_refused(user_client, market):
    await post(user_client, tx(amount="1.5"))
    await post(user_client, tx("SELL", amount="1", at=FROZEN_NOW - timedelta(days=1)))
    response = await user_client.post(TRANSACTIONS, json=tx("SELL", amount="1", at=FROZEN_NOW - timedelta(hours=1)))
    assert response.status_code == 409
    assert response.json()["code"] == "INSUFFICIENT_BALANCE" and "short by 0.5" in response.json()["detail"]


async def test_a_sale_back_dated_before_the_buy_is_refused(user_client, market):
    await post(user_client, tx(amount="1", at=FROZEN_NOW - timedelta(days=3)))
    response = await user_client.post(TRANSACTIONS, json=tx("SELL", amount="1", at=FROZEN_NOW - timedelta(days=4)))
    assert response.status_code == 409


async def test_edits_and_deletes_that_would_break_an_earlier_moment_are_refused(user_client, market):
    buy = await post(user_client, tx(amount="2", at=FROZEN_NOW - timedelta(days=5)))
    sale = await post(user_client, tx("SELL", amount="1.5", at=FROZEN_NOW - timedelta(days=2)))
    for change in ({"amount": "1"}, {"executedAt": (FROZEN_NOW - timedelta(days=1)).isoformat()}):
        response = await user_client.patch(f"{TRANSACTIONS}/{buy['id']}", json=change)
        assert response.status_code == 409, change
    assert (await user_client.delete(f"{TRANSACTIONS}/{buy['id']}")).status_code == 409
    assert (await user_client.patch(f"{TRANSACTIONS}/{sale['id']}", json={"amount": "2.5"})).status_code == 409
    # Nothing changed.
    assert (await user_client.get(f"{TRANSACTIONS}/{buy['id']}")).json()["amount"] == "2"
    # Allowed: a smaller sale, then removing it, then the buy.
    edited = await user_client.patch(f"{TRANSACTIONS}/{sale['id']}", json={"amount": "1", "note": "fixed"})
    assert edited.status_code == 200 and edited.json()["amount"] == "1" and edited.json()["note"] == "fixed"
    assert (await user_client.delete(f"{TRANSACTIONS}/{sale['id']}")).status_code == 204
    assert (await user_client.delete(f"{TRANSACTIONS}/{buy['id']}")).status_code == 204


async def test_patch_rules(user_client, market):
    buy = await post(user_client, tx(note="hello"))
    url = f"{TRANSACTIONS}/{buy['id']}"
    for body in ({"type": "SELL"}, {"coinId": "ethereum"}, {"amount": None}, {"amount": "0"}):
        assert (await user_client.patch(url, json=body)).status_code == 422, body
    cleared = (await user_client.patch(url, json={"note": None})).json()
    assert cleared["note"] is None and cleared["amount"] == "1"
    assert (await user_client.patch(url, json={})).json()["updatedAt"] == cleared["updatedAt"]


async def test_deleting_is_idempotent_and_the_id_stays_spent(user_client, market):
    body = tx()
    created = await post(user_client, body)
    url = f"{TRANSACTIONS}/{created['id']}"
    assert (await user_client.delete(url)).status_code == 204
    assert (await user_client.delete(url)).status_code == 204
    assert (await user_client.get(url)).status_code == 404
    assert (await user_client.patch(url, json={"amount": "2"})).status_code == 404
    # A late retry of the create can't bring it back.
    assert (await user_client.post(TRANSACTIONS, json=body)).status_code == 409
    assert (await user_client.delete(f"{TRANSACTIONS}/{uuid.uuid4()}")).status_code == 404
    assert (await user_client.get(PORTFOLIO)).json()["positions"] == []


async def test_two_phones_selling_at_once_cannot_both_win(user_client, client, market, monkeypatch):
    """
    1.5 BTC held; both phones sell 1 at the same instant. The pause after
    each balance check makes the race happen every time: without the
    per-person lock both checks pass (neither sees the other's sale) and
    the ledger ends at -0.5.
    """
    await post(user_client, tx(amount="1.5"))
    async def paused_check_balance(self, coin_id):
        await original(self, coin_id)
        await asyncio.sleep(0.2)  # the other request runs its check now

    original = portfolio_service.PortfolioService._check_balance
    monkeypatch.setattr(portfolio_service.PortfolioService, "_check_balance", paused_check_balance)
    tokens = await login(client, "sara@example.com")
    async with make_client(bearer(tokens)) as second_phone:
        first, second = await asyncio.gather(
            user_client.post(TRANSACTIONS, json=tx("SELL", amount="1", at=FROZEN_NOW - timedelta(hours=2))),
            second_phone.post(TRANSACTIONS, json=tx("SELL", amount="1", at=FROZEN_NOW - timedelta(hours=1))),
        )
    assert sorted([first.status_code, second.status_code]) == [201, 409]
    held = position((await user_client.get(PORTFOLIO)).json(), "bitcoin")["amount"]
    assert held == "0.5"


# ------------------------------------------------------------------ positions


async def test_a_closed_position_without_a_price_doesnt_make_the_totals_incomplete(user_client, market):
    async with TestSessionLocal() as session:
        session.add(Coin(id="old-coin", symbol="OLD", name="Old Coin", rank=None, market_cap=D(0), volume_24h=D(0),
                         circulating_supply=D(0), all_time_high=D(1), is_listed=False))
        await session.commit()
    await post(user_client, tx(coin="old-coin", amount="5", price="1", at=FROZEN_NOW - timedelta(days=3)))
    await post(user_client, tx("SELL", coin="old-coin", amount="5", price="2", at=FROZEN_NOW - timedelta(days=2)))
    body = (await user_client.get(PORTFOLIO)).json()
    assert body["complete"] is True and body["realizedPnl"] == "5"
    assert position(body, "old-coin")["price"] is None
    # Still holding some: now the totals ARE incomplete.
    await post(user_client, tx(coin="old-coin", amount="1", price="1", at=FROZEN_NOW - timedelta(days=1)))
    assert (await user_client.get(PORTFOLIO)).json()["complete"] is False


async def test_positions_cost_basis_and_profit(user_client, market):
    price = await bitcoin_price(user_client)
    await post(user_client, tx(amount="1", price="30000", fee="10", at=FROZEN_NOW - timedelta(days=10)))
    await post(user_client, tx(amount="1", price="40000", at=FROZEN_NOW - timedelta(days=9)))
    await post(user_client, tx("SELL", amount="1.5", price="50000", fee="5", at=FROZEN_NOW - timedelta(days=1)))
    await post(user_client, tx(coin="ethereum", amount="2", price="1000", at=FROZEN_NOW - timedelta(days=2)))
    await post(user_client, tx(coin="solana", amount="3", price="100", at=FROZEN_NOW - timedelta(days=8)))
    await post(user_client, tx("SELL", coin="solana", amount="3", price="90", at=FROZEN_NOW - timedelta(days=7)))
    body = (await user_client.get(PORTFOLIO)).json()
    bitcoin = position(body, "bitcoin")
    # Sold: the whole 30,010 lot and half the 40,000 one; proceeds 74,995.
    assert bitcoin["amount"] == "0.5" and bitcoin["costBasis"] == "20000" and bitcoin["averageCost"] == "40000"
    assert bitcoin["realizedPnl"] == "24985"
    assert D(bitcoin["value"]) == price * D("0.5")
    assert D(bitcoin["unrealizedPnl"]) == price * D("0.5") - 20000
    solana = position(body, "solana")
    assert solana["amount"] == "0" and solana["realizedPnl"] == "-30" and solana["averageCost"] is None
    assert body["positions"][-1]["coinId"] == "solana"  # closed positions last
    assert body["realizedPnl"] == "24955"
    assert D(body["totalPnl"]) == D(body["realizedPnl"]) + D(body["unrealizedPnl"])
    allocations = [D(item["allocationPct"]) for item in body["positions"] if item["allocationPct"] is not None]
    assert abs(sum(allocations) - 100) <= D("0.02")
    assert bitcoin["transactions"] == 3 and bitcoin["priceStale"] is False


# ------------------------------------------------------------------ currencies


async def test_a_euro_purchase_keeps_its_days_rate_and_shows_exactly_in_euros(user_client, market):
    await add_rates({THURSDAY: {"EUR": "0.9", "GBP": "0.8"}, FRIDAY: {"EUR": "0.8", "GBP": "0.75"}})
    saturday = datetime(2026, 12, 12, 9, 0, tzinfo=UTC)
    created = await post(user_client, tx(amount="1", price="36000", currency="EUR", at=saturday))
    assert created["usdRate"] == "0.8" and created["rateDate"] == FRIDAY.isoformat()  # Saturday: Friday's rate
    euros = position((await user_client.get(PORTFOLIO, params={"currency": "EUR"})).json(), "bitcoin")
    assert euros["costBasis"] == "36000"  # exactly what was typed
    dollars = position((await user_client.get(PORTFOLIO, params={"currency": "USD"})).json(), "bitcoin")
    assert dollars["costBasis"] == "45000"  # 36,000 / 0.8
    pounds = position((await user_client.get(PORTFOLIO, params={"currency": "GBP"})).json(), "bitcoin")
    assert pounds["costBasis"] == "33750"  # 45,000 × Friday's 0.75
    # The current value uses TODAY's rate (Sunday: still Friday's).
    price = await bitcoin_price(user_client)
    assert D(euros["price"]) == price * D("0.8")


async def test_dollar_purchases_on_different_days_cost_their_own_days_euros(user_client, market):
    await add_rates({THURSDAY: {"EUR": "0.9"}, FRIDAY: {"EUR": "0.8"}})
    await post(user_client, tx(amount="1", price="1000", at=datetime(2026, 12, 10, 12, tzinfo=UTC)))
    await post(user_client, tx(amount="1", price="1000", at=datetime(2026, 12, 11, 12, tzinfo=UTC)))
    euros = position((await user_client.get(PORTFOLIO, params={"currency": "EUR"})).json(), "bitcoin")
    assert euros["costBasis"] == "1700"  # 900 on Thursday + 800 on Friday, not 2 × today's


async def test_a_revised_rate_never_changes_what_you_typed(user_client, market):
    """If the ECB ever revises a published rate, a euro cost shown in euros stays exactly what was typed."""
    await add_rates({FRIDAY: {"EUR": "0.8"}})
    await post(user_client, tx(amount="1", price="36000", currency="EUR", at=datetime(2026, 12, 11, 17, tzinfo=UTC)))
    async with TestSessionLocal() as session:
        row = await session.get(FxRate, ("EUR", FRIDAY))
        row.rate = D("0.81")
        await session.commit()
    euros = position((await user_client.get(PORTFOLIO, params={"currency": "EUR"})).json(), "bitcoin")
    assert euros["costBasis"] == "36000"


async def test_the_default_currency_is_the_one_in_your_settings(user_client, market):
    await add_rates({FRIDAY: {"EUR": "0.8"}})
    await user_client.patch(f"{API}/me/settings", json={"currency": "EUR"})
    body = (await user_client.get(PORTFOLIO)).json()
    assert body["currency"] == "EUR" and body["rate"] == "0.8" and body["rateDate"] == FRIDAY.isoformat()


async def test_without_rates_currencies_other_than_usd_say_so(user_client, market):
    response = await user_client.post(TRANSACTIONS, json=tx(currency="EUR"))
    assert response.status_code == 422 and response.json()["code"] == "FX_RATE_UNAVAILABLE"
    await post(user_client, tx())
    response = await user_client.get(PORTFOLIO, params={"currency": "JPY"})
    assert response.status_code == 422 and response.json()["code"] == "FX_RATE_UNAVAILABLE"
    assert (await user_client.get(PORTFOLIO, params={"currency": "USD"})).status_code == 200


async def test_changing_the_currency_or_the_day_takes_that_days_rate(user_client, market):
    await add_rates({THURSDAY: {"EUR": "0.9"}, FRIDAY: {"EUR": "0.8"}})
    created = await post(user_client, tx(currency="USD", at=datetime(2026, 12, 11, 12, tzinfo=UTC)))
    url = f"{TRANSACTIONS}/{created['id']}"
    in_euros = (await user_client.patch(url, json={"currency": "EUR"})).json()
    assert in_euros["usdRate"] == "0.8" and in_euros["rateDate"] == FRIDAY.isoformat()
    moved = (await user_client.patch(url, json={"executedAt": "2026-12-10T12:00:00Z"})).json()
    assert moved["usdRate"] == "0.9" and moved["rateDate"] == THURSDAY.isoformat()


async def test_a_provisional_rate_becomes_final_when_the_days_rate_arrives(user_client, market):
    """A euro buy entered Friday morning gets Thursday's rate; Friday's arrives later that day."""
    await add_rates({THURSDAY: {"EUR": "0.9"}})
    friday_morning = datetime(2026, 12, 11, 9, 0, tzinfo=UTC)
    saturday = datetime(2026, 12, 12, 9, 0, tzinfo=UTC)
    buy = await post(user_client, tx(currency="EUR", at=friday_morning))
    weekend = await post(user_client, tx(currency="EUR", at=saturday, amount="2"))
    assert buy["rateDate"] == THURSDAY.isoformat() and weekend["rateDate"] == THURSDAY.isoformat()
    async with TestSessionLocal() as session:
        version = await session.scalar(select(Portfolio.version))
        assert await refix_provisional_rates(session, FROZEN_NOW) == 0  # nothing newer yet
    await add_rates({FRIDAY: {"EUR": "0.8"}})
    async with TestSessionLocal() as session:
        assert await refix_provisional_rates(session, FROZEN_NOW) == 2
        assert await refix_provisional_rates(session, FROZEN_NOW) == 0  # final now
        assert await session.scalar(select(Portfolio.version)) == version + 1
    for created in (buy, weekend):
        after = (await user_client.get(f"{TRANSACTIONS}/{created['id']}")).json()
        assert after["usdRate"] == "0.8" and after["rateDate"] == FRIDAY.isoformat()


async def test_old_transactions_are_never_refixed(user_client, market, monkeypatch):
    monkeypatch.setattr(settings, "portfolio_refix_days", 1)
    await add_rates({THURSDAY: {"EUR": "0.9"}})
    await post(user_client, tx(currency="EUR", at=datetime(2026, 12, 11, 9, tzinfo=UTC)))
    await add_rates({FRIDAY: {"EUR": "0.8"}})
    async with TestSessionLocal() as session:
        assert await refix_provisional_rates(session, FROZEN_NOW) == 0


# ------------------------------------------------------------------ the import


async def test_the_import_turns_holdings_into_buys_and_can_run_twice(user_client, client, market):
    ids = [str(uuid.uuid4()) for _ in range(4)]
    items = [
        {"id": ids[0], "coinId": "bitcoin", "amount": "0.5", "buyPrice": "40000", "addedAt": "2026-11-01T10:00:00Z"},
        {"id": ids[1], "coinId": "ethereum", "amount": "2", "buyPrice": "2000"},
        {"id": ids[2], "coinId": "old-coin", "amount": "1", "buyPrice": "1"},
        {"id": ids[3], "coinId": "bitcoin", "amount": "1", "buyPrice": "1", "addedAt": "2030-01-01T00:00:00Z"},
        {"id": ids[0], "coinId": "bitcoin", "amount": "0.5", "buyPrice": "40000"},  # listed twice
    ]
    first = (await user_client.post(f"{PORTFOLIO}/import", json={"items": items})).json()
    assert first["imported"] == 3 and first["alreadyThere"] == 0
    assert first["skipped"] == [{"id": ids[2], "reason": "UNKNOWN_COIN"}]
    page = (await user_client.get(TRANSACTIONS)).json()["items"]
    by_id = {item["id"]: item for item in page}
    assert by_id[ids[0]]["type"] == "BUY" and by_id[ids[0]]["executedAt"] == "2026-11-01T10:00:00.000Z"
    assert by_id[ids[3]]["executedAt"] == "2026-12-13T12:00:30.000Z"  # a future time became now
    # Edited and deleted since: a re-run leaves both alone.
    await user_client.patch(f"{TRANSACTIONS}/{ids[0]}", json={"amount": "0.4"})
    await user_client.delete(f"{TRANSACTIONS}/{ids[1]}")
    again = (await user_client.post(f"{PORTFOLIO}/import", json={"items": items})).json()
    assert again["imported"] == 0 and again["alreadyThere"] == 3
    assert (await user_client.get(f"{TRANSACTIONS}/{ids[0]}")).json()["amount"] == "0.4"
    # Someone else's id is never touched.
    await create_user("omar@example.com")
    async with make_client(bearer(await login(client, "omar@example.com"))) as omar:
        theirs = (await omar.post(f"{PORTFOLIO}/import", json={"items": items[:1]})).json()
    assert theirs["skipped"] == [{"id": ids[0], "reason": "ID_TAKEN"}]


async def test_the_import_stops_at_the_limit(user_client, market, monkeypatch):
    monkeypatch.setattr(settings, "portfolio_max_transactions", 2)
    items = [{"id": str(uuid.uuid4()), "coinId": "bitcoin", "amount": "1", "buyPrice": "1"} for _ in range(3)]
    body = (await user_client.post(f"{PORTFOLIO}/import", json={"items": items})).json()
    assert body["imported"] == 2 and body["skipped"] == [{"id": items[2]["id"], "reason": "PORTFOLIO_FULL"}]
    response = await user_client.post(TRANSACTIONS, json=tx())
    assert response.status_code == 422 and response.json()["code"] == "PORTFOLIO_FULL"


# ------------------------------------------------------------------ pages and privacy


async def test_pages_newest_first_and_a_coin_filter(user_client, market):
    created = []
    for days in range(5):
        created.append(await post(user_client, tx(coin="bitcoin" if days % 2 else "ethereum",
                                                  at=FROZEN_NOW - timedelta(days=days + 1))))
    seen = []
    cursor = None
    while True:
        params = {"limit": 2}
        if cursor:
            params["cursor"] = cursor
        page = (await user_client.get(TRANSACTIONS, params=params)).json()
        assert len(page["items"]) <= 2
        seen.extend(item["id"] for item in page["items"])
        cursor = page["nextCursor"]
        if cursor is None:
            break
    assert seen == [item["id"] for item in created]  # newest first, each once
    only = (await user_client.get(TRANSACTIONS, params={"coinId": "bitcoin"})).json()["items"]
    assert [item["coinId"] for item in only] == ["bitcoin", "bitcoin"]
    assert (await user_client.get(TRANSACTIONS, params={"cursor": "not-ours"})).status_code == 422
    assert (await user_client.get(TRANSACTIONS, params={"limit": 0})).status_code == 422


async def test_each_person_sees_only_their_own(user_client, client, market):
    mine = await post(user_client, tx())
    await create_user("omar@example.com")
    async with make_client(bearer(await login(client, "omar@example.com"))) as omar:
        assert (await omar.get(TRANSACTIONS)).json()["items"] == []
        assert (await omar.get(PORTFOLIO)).json()["positions"] == []
        url = f"{TRANSACTIONS}/{mine['id']}"
        assert (await omar.get(url)).status_code == 404
        assert (await omar.patch(url, json={"amount": "5"})).status_code == 404
        assert (await omar.delete(url)).status_code == 404


async def test_a_deleted_account_takes_its_ledger_with_it(user_client, market):
    await post(user_client, tx())
    async with TestSessionLocal() as session:
        user = await session.scalar(select(User).where(User.email == "sara@example.com"))
        await session.delete(user)
        await session.commit()
        assert await session.scalar(select(func.count()).select_from(PortfolioTransaction)) == 0
        assert await session.scalar(select(func.count()).select_from(Portfolio)) == 0


# ------------------------------------------------------------------ history


@pytest.fixture
async def hourly_prices(market):
    """Bitcoin's hourly close is 100 for the last 10 days; ethereum has no candles at all."""
    async with TestSessionLocal() as session:
        this_hour = floor_to(FROZEN_NOW, HOUR)
        for index in range(1, 10 * 24 + 1):
            bucket = this_hour - index * HOUR
            session.add(HourCandle(coin_id="bitcoin", bucket_start=bucket, open=D(100), high=D(100), low=D(100),
                                   close=D(100), volume=None))
        await session.commit()


async def test_the_value_history_follows_what_you_held(user_client, hourly_prices):
    bought = floor_to(FROZEN_NOW, HOUR) - 72 * HOUR + timedelta(minutes=30)
    sold = floor_to(FROZEN_NOW, HOUR) - 24 * HOUR + timedelta(minutes=30)
    await post(user_client, tx(amount="2", at=bought))
    await post(user_client, tx("SELL", amount="1.5", at=sold))
    await post(user_client, tx(coin="ethereum", amount="1", at=bought))
    body = (await user_client.get(f"{PORTFOLIO}/history", params={"range": "7D"})).json()
    assert body["range"] == "7D" and body["resolution"] == "1h" and body["currency"] == "USD"
    points = body["points"]
    assert points[0]["time"] == (bought + timedelta(minutes=30)).strftime("%Y-%m-%dT%H:%M:%S.000Z")  # no zeros before
    values = {point["time"]: point["value"] for point in points}
    assert values[(sold - timedelta(minutes=30)).strftime("%Y-%m-%dT%H:%M:%S.000Z")] == "200"  # 2 BTC × 100
    assert values[(sold + timedelta(minutes=30)).strftime("%Y-%m-%dT%H:%M:%S.000Z")] == "50"   # 0.5 BTC × 100
    assert body["missingPrices"] == ["ethereum"]


async def test_the_value_history_in_euros_uses_each_days_rate(user_client, hourly_prices):
    await add_rates({THURSDAY: {"EUR": "0.9"}, FRIDAY: {"EUR": "0.8"}})
    await post(user_client, tx(amount="1", at=datetime(2026, 12, 9, 0, 30, tzinfo=UTC)))
    body = (await user_client.get(f"{PORTFOLIO}/history", params={"range": "7D", "currency": "EUR"})).json()
    values = {point["time"]: point["value"] for point in body["points"]}
    assert values["2026-12-10T12:00:00.000Z"] == "90"   # Thursday's rate
    assert values["2026-12-11T00:00:00.000Z"] == "90"   # midnight = the close of Thursday
    assert values["2026-12-12T12:00:00.000Z"] == "80"   # Saturday: Friday's
    assert "2026-12-09T12:00:00.000Z" not in values     # no rate known that early: no point


async def test_the_history_is_cached_and_a_write_rebuilds_it(user_client, hourly_prices, query_counter):
    await post(user_client, tx(amount="1", at=FROZEN_NOW - timedelta(days=2)))
    url = f"{PORTFOLIO}/history"
    first = (await user_client.get(url, params={"range": "7D"})).json()
    query_counter.reset()
    assert (await user_client.get(url, params={"range": "7D"})).json() == first
    cached_queries = query_counter.count
    await post(user_client, tx(amount="1", at=FROZEN_NOW - timedelta(days=2)))
    query_counter.reset()
    rebuilt = (await user_client.get(url, params={"range": "7D"})).json()
    assert query_counter.count > cached_queries  # built again
    assert rebuilt["points"][-1]["value"] == "200"


async def test_a_coin_whose_candles_stopped_isnt_priced_from_old_ones(user_client, hourly_prices):
    """Ethereum's last candle is 5 days old: past the 7D range's 2-day lookback it adds nothing."""
    last = floor_to(FROZEN_NOW, HOUR) - 5 * 24 * HOUR
    async with TestSessionLocal() as session:
        session.add(HourCandle(coin_id="ethereum", bucket_start=last, open=D(10), high=D(10), low=D(10), close=D(10),
                               volume=None))
        await session.commit()
    await post(user_client, tx(coin="ethereum", amount="1", at=last - HOUR))
    body = (await user_client.get(f"{PORTFOLIO}/history", params={"range": "7D"})).json()
    values = {point["time"]: point["value"] for point in body["points"]}
    assert values[(last + 2 * HOUR).strftime("%Y-%m-%dT%H:%M:%S.000Z")] == "10"
    assert values[(last + 3 * 24 * HOUR).strftime("%Y-%m-%dT%H:%M:%S.000Z")] == "0"
    assert body["missingPrices"] == ["ethereum"]


async def test_no_transactions_no_history_and_bad_ranges(user_client, hourly_prices):
    body = (await user_client.get(f"{PORTFOLIO}/history", params={"range": "ALL"})).json()
    assert body["points"] == []
    assert (await user_client.get(f"{PORTFOLIO}/history", params={"range": "LIVE"})).status_code == 422
