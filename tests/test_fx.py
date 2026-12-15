"""
Phase 6A, FX rates: Frankfurter's answers (a fake on httpx.MockTransport,
shaped like the real one checked on 2026-12-16), the worker's refresh, the
rate in force on any day, staleness, and GET /v1/fx.
"""

import json
from datetime import date, timedelta
from decimal import Decimal

import httpx
import pytest
from sqlalchemy import func, select, text

from app.core.config import settings
from app.integrations.frankfurter import FrankfurterClient, FxSourceError
from app.models import FxRate
from app.services.fx import RATES_ON_SQL, rates_on, refresh_rates
from tests.conftest import API, TestSessionLocal

FX = f"{API}/fx"
TODAY = date(2026, 12, 13)  # the frozen clock's day: a Sunday


def business_days(start: date, end: date) -> list[date]:
    days = []
    day = start
    while day <= end:
        if day.weekday() < 5:
            days.append(day)
        day = day + timedelta(days=1)
    return days


def eur_rate(day: date) -> str:
    """A rate that differs every day, so a wrong day shows: 0.9 + day-of-year / 100000."""
    return f"0.9{day.timetuple().tm_yday:05d}"


class FakeFrankfurter:
    """Answers like api.frankfurter.dev/v1/{start}..: business days up to `latest`, 404 past it."""

    def __init__(self, latest: date):
        self.latest = latest
        self.calls: list[date] = []
        self.status = 200

    def handle(self, request: httpx.Request) -> httpx.Response:
        start = date.fromisoformat(request.url.path.split("/")[-1].removesuffix(".."))
        self.calls.append(start)
        assert request.url.params["base"] == "USD"
        if self.status != 200:
            return httpx.Response(self.status, text="oops")
        if start > self.latest:
            return httpx.Response(404, json={"message": "not found"})
        # Like the real API: a range starting on a weekend also returns the Friday before.
        first = start
        while first.weekday() >= 5:
            first = first - timedelta(days=1)
        rates = {}
        for day in business_days(first, self.latest):
            rates[day.isoformat()] = {"EUR": eur_rate(day), "GBP": "0.7797", "JPY": "162.04"}
        text = json.dumps({"amount": 1.0, "base": "USD", "start_date": first.isoformat(),
                           "end_date": self.latest.isoformat(), "rates": rates})
        # Real numbers, not strings: the client must parse them as Decimal.
        for value in ("0.7797", "162.04"):
            text = text.replace(f'"{value}"', value)
        for day in rates:
            text = text.replace(f'"{eur_rate(date.fromisoformat(day))}"', eur_rate(date.fromisoformat(day)))
        return httpx.Response(200, text=text)


@pytest.fixture
async def frankfurter():
    fake = FakeFrankfurter(latest=date(2026, 12, 11))  # Friday: the newest rate on a Sunday
    http = httpx.AsyncClient(transport=httpx.MockTransport(fake.handle), base_url="https://fx.test/v1")
    yield fake, FrankfurterClient(http)
    await http.aclose()


async def refresh(client, today=TODAY) -> int:
    async with TestSessionLocal() as session:
        return await refresh_rates(session, client, today)


async def test_the_first_run_loads_the_history_in_one_call(frankfurter, monkeypatch):
    fake, client = frankfurter
    monkeypatch.setattr(settings, "fx_history_start", date(2026, 1, 1))
    added = await refresh(client)
    assert fake.calls == [date(2026, 1, 1)]
    days = business_days(date(2026, 1, 1), date(2026, 12, 11))
    assert added == 3 * len(days)
    async with TestSessionLocal() as session:
        stored = await session.get(FxRate, ("EUR", date(2026, 12, 11)))
        assert stored.rate == Decimal(eur_rate(date(2026, 12, 11)))  # exact: parsed as Decimal, not float
        assert await session.scalar(select(func.min(FxRate.day))) == date(2026, 1, 1)


async def test_later_runs_ask_only_for_the_days_after_the_newest(frankfurter, monkeypatch):
    fake, client = frankfurter
    monkeypatch.setattr(settings, "fx_history_start", date(2026, 12, 1))
    await refresh(client)
    fake.calls.clear()
    assert await refresh(client) == 0  # Sunday: nothing new since Friday (a 404 from the source)
    assert fake.calls == [date(2026, 12, 12)]
    fake.latest = date(2026, 12, 14)  # Monday's rates published
    assert await refresh(client, today=date(2026, 12, 14)) == 3
    fake.calls.clear()
    assert await refresh(client, today=date(2026, 12, 14)) == 0
    assert fake.calls == []  # tomorrow can't have rates yet: no call at all


async def test_a_range_from_a_saturday_returns_only_days_from_that_saturday(frankfurter):
    """The real API also sends the Friday BEFORE a weekend start (checked live); the client drops it."""
    fake, client = frankfurter
    fake.latest = date(2026, 12, 14)
    rates = await client.rates(date(2026, 12, 12), ("EUR",))
    assert list(rates) == [date(2026, 12, 14)]


async def test_a_failing_source_raises_and_changes_nothing(frankfurter, monkeypatch):
    fake, client = frankfurter
    monkeypatch.setattr(settings, "fx_history_start", date(2026, 12, 1))
    fake.status = 503
    with pytest.raises(FxSourceError):
        await refresh(client)
    async with TestSessionLocal() as session:
        assert await session.scalar(select(func.count()).select_from(FxRate)) == 0


@pytest.mark.parametrize("text", ['{"rates": {}}', "not json", '{"base": "EUR", "rates": {}}'])
async def test_bodies_we_cant_trust_are_errors(text):
    http = httpx.AsyncClient(transport=httpx.MockTransport(lambda request: httpx.Response(200, text=text)),
                             base_url="https://fx.test/v1")
    with pytest.raises(FxSourceError):
        await FrankfurterClient(http).rates(date(2026, 12, 1), ("EUR",))
    await http.aclose()


async def test_the_rate_for_a_day_is_the_last_published_on_or_before_it(frankfurter, monkeypatch):
    _, client = frankfurter
    monkeypatch.setattr(settings, "fx_history_start", date(2026, 12, 1))
    await refresh(client)
    async with TestSessionLocal() as session:
        sunday = await rates_on(session, date(2026, 12, 13))
        assert sunday.day == date(2026, 12, 11)  # Friday's
        assert sunday.rate("EUR") == Decimal(eur_rate(date(2026, 12, 11)))
        assert sunday.rate("USD") == 1
        wednesday = await rates_on(session, date(2026, 12, 9))
        assert wednesday.rate("EUR") == Decimal(eur_rate(date(2026, 12, 9)))
        before_history = await rates_on(session, date(2026, 11, 1))
        assert before_history.day is None and before_history.rates == {"USD": 1}


async def test_the_rate_lookup_probes_the_index_and_never_sorts(db):
    """
    Found live: DISTINCT ON sorted all 12,648 rows per request (9.7 ms).
    With sequential scans off, the planner must still find a plan with NO
    Sort node: the LATERAL ... LIMIT 1 per currency does; DISTINCT ON can't.
    """
    await db.execute(text("SET LOCAL enable_seqscan = off"))
    plan = await db.execute(text("EXPLAIN " + str(RATES_ON_SQL)), {"day": TODAY, "quotes": ["EUR", "GBP", "JPY"]})
    lines = [row[0] for row in plan.all()]
    assert not any("Sort" in line for line in lines), lines
    assert any("Index Scan Backward" in line for line in lines), lines


async def test_get_fx_serves_the_newest_rates_with_cache_headers(client, frankfurter, monkeypatch):
    _, fx_client = frankfurter
    monkeypatch.setattr(settings, "fx_history_start", date(2026, 12, 1))
    await refresh(fx_client)
    response = await client.get(FX)
    assert response.status_code == 200
    assert response.json() == {
        "base": "USD",
        "date": "2026-12-11",
        "rates": {"EUR": eur_rate(date(2026, 12, 11)), "GBP": "0.7797", "JPY": "162.04", "USD": "1"},
        "stale": False,
        "source": "European Central Bank reference rates, via Frankfurter",
    }
    assert response.headers["cache-control"] == "public, max-age=3600"
    again = await client.get(FX, headers={"If-None-Match": response.headers["etag"]})
    assert again.status_code == 304


async def test_get_fx_for_a_past_day(client, frankfurter, monkeypatch):
    _, fx_client = frankfurter
    monkeypatch.setattr(settings, "fx_history_start", date(2026, 11, 1))
    await refresh(fx_client)
    response = await client.get(FX, params={"date": "2026-11-15"})  # a Sunday
    body = response.json()
    assert body["date"] == "2026-11-13" and body["rates"]["EUR"] == eur_rate(date(2026, 11, 13))
    assert body["stale"] is False
    assert response.headers["cache-control"] == "public, max-age=86400"  # the past doesn't change
    assert (await client.get(FX, params={"date": "2026-12-14"})).status_code == 422  # the future
    assert (await client.get(FX, params={"date": "13/12/2026"})).status_code == 422


async def test_old_rates_are_served_but_marked_stale(client, frankfurter, monkeypatch, frozen_clock):
    _, fx_client = frankfurter
    monkeypatch.setattr(settings, "fx_history_start", date(2026, 12, 1))
    await refresh(fx_client)
    frozen_clock.set("2026-12-16T12:00:00+00:00")  # Friday's rate on Wednesday: 5 days, still fine
    assert (await client.get(FX)).json()["stale"] is False
    frozen_clock.set("2026-12-17T12:00:00+00:00")  # 6 days: the worker can't reach the source
    body = (await client.get(FX)).json()
    assert body["stale"] is True and body["rates"]["GBP"] == "0.7797"


async def test_no_rates_yet(client):
    body = (await client.get(FX)).json()
    assert body == {"base": "USD", "date": None, "rates": {"USD": "1"}, "stale": True,
                    "source": "European Central Bank reference rates, via Frankfurter"}
