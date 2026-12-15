"""
Frankfurter: the European Central Bank's reference rates as JSON (Phase 6A).

    GET https://api.frankfurter.dev/v1/2026-12-10..?base=USD&symbols=EUR,GBP,JPY
    {"amount": 1.0, "base": "USD", "start_date": "2026-12-10", "end_date": "2026-12-15",
     "rates": {"2026-12-10": {"EUR": 0.92123, "GBP": 0.76848, "JPY": 161.2}, ...}}

WHY THIS SOURCE: free, no key, no account, and the numbers are the ECB's
own (published once per business day, around 16:00 Frankfurt time). One
call returns any range: 2010 to today is ~4,300 days in ~240 KB, so the
first run needs ONE request (measured: 2,923 days since 2015 in 1.5 s).

WHAT IT DOESN'T HAVE: weekends and ECB holidays (no rows: the rate of a
Sunday is Friday's), and intraday rates. For a portfolio app that's the
convention anyway: a crypto price is converted at its day's reference rate.

Moved in 2025 from api.frankfurter.app (which now answers 301) to
api.frankfurter.dev/v1. Found while planning this phase: `httpx` doesn't
follow redirects by default, and silently following one to an unknown host
would be worse, so the base URL is a setting.

Numbers are parsed with parse_float=Decimal (as CoinGecko's, Phase 3): a
float can't hold 0.93171 exactly.
"""

import json
from datetime import date
from decimal import Decimal

import httpx


class FxSourceError(Exception):
    """The call failed (network, an HTTP error, a body we can't read)."""


class FrankfurterClient:
    def __init__(self, http: httpx.AsyncClient):
        self.http = http

    async def rates(self, start: date, quotes: tuple[str, ...]) -> dict[date, dict[str, Decimal]]:
        """
        Every published day from `start` to the latest: {day: {"EUR": rate, ...}}
        where 1 USD = rate units of the currency. Empty when nothing has
        been published since `start` (asked on a Sunday for Saturday on).
        """
        path = f"/{start.isoformat()}.."
        params = {"base": "USD", "symbols": ",".join(quotes)}
        try:
            response = await self.http.get(path, params=params)
        except httpx.HTTPError as error:
            raise FxSourceError(f"{path}: {type(error).__name__}") from error
        # Frankfurter answers 404 for a range that starts in the future
        # ("not found"), which for us just means "nothing new yet".
        if response.status_code == 404:
            return {}
        if response.status_code != 200:
            raise FxSourceError(f"{path}: HTTP {response.status_code}")
        try:
            body = json.loads(response.text, parse_float=Decimal)
        except ValueError as error:
            raise FxSourceError(f"{path}: not JSON") from error
        if not isinstance(body, dict) or body.get("base") != "USD" or not isinstance(body.get("rates"), dict):
            raise FxSourceError(f"{path}: unexpected body")

        result = {}
        for day_text, by_currency in body["rates"].items():
            try:
                day = date.fromisoformat(day_text)
            except ValueError:
                raise FxSourceError(f"{path}: bad day {day_text!r}")
            if day < start or not isinstance(by_currency, dict):
                continue  # a range answer can start at the last business day BEFORE `start`
            rates = {}
            for quote in quotes:
                value = by_currency.get(quote)
                if isinstance(value, int):
                    value = Decimal(value)
                if isinstance(value, Decimal) and value > 0:
                    rates[quote] = value
            if rates:
                result[day] = rates
        return result
