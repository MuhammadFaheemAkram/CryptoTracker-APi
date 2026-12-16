"""
FX rates: keeping them (the worker) and reading them (the API, Phase 6B's ledger).

THE PROBLEM IT FIXES. Both apps say it in their own docs: "prices are
reformatted, never re-rated". Pick EUR in Settings and Bitcoin shows
"€45,623.73", the USD number with a euro sign: wrong by 7 %. The fix is a
rate: 1 USD = 0.93171 EUR on 2026-12-15, so Bitcoin is €42,507.92.

WHERE RATES COME FROM: the ECB's reference rates (app/integrations/frankfurter.py),
one per currency per business day, stored in fx_rates.

    worker, every hour   refresh_rates(): ask for the days after the newest
                         one we have. The first run loads everything since
                         fx_history_start in ONE call. Most hourly runs ask
                         for "tomorrow" and get "nothing yet" (a 404): one
                         small request, and the new rate lands within an
                         hour of the ECB publishing it.

THE RATE FOR A DAY = THE LAST ONE PUBLISHED ON OR BEFORE IT. No rates on
weekends and holidays, so Sunday uses Friday's. One query does it for every
currency: per currency, walk the (quote, day) primary key BACKWARDS from
the day and stop at the first row (LATERAL ... ORDER BY day DESC LIMIT 1).

    Found in the live check: the first version, the textbook
    `SELECT DISTINCT ON (quote) ... ORDER BY quote, day DESC`, read and
    SORTED all 12,648 rows (16 years × 3 currencies) for every request:
    9.7 ms, and GET /fx answered in 12.6 ms when everything else took 2.
    The index is (quote ASC, day ASC); "quote ASC, day DESC" is neither
    that order nor its exact reverse, so PostgreSQL couldn't use it.
    Three LIMIT 1 probes: 0.06 ms. tests/test_fx.py checks the plan has
    no Sort.

STALE: the newest rate is normally 0-3 days old (Friday's on Monday
morning). Older than settings.fx_stale_days means the worker can't reach
the source: the API still answers with the last rates, and says
"stale": true, the same idea as a stale quote (Phase 3).

Android analogy: a Repository with a Room cache that a WorkManager job
refreshes; readers never call the network.
"""

import bisect
import logging
from datetime import date, timedelta
from decimal import Decimal

from sqlalchemy import func, select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.integrations.frankfurter import FrankfurterClient
from app.models.account_data import QUOTE_CURRENCIES, FxRate

logger = logging.getLogger(__name__)

BASE_CURRENCY = "USD"
# asyncpg allows 32,767 parameters per statement: 3 per row, so batches of
# 2,000 rows (the first run inserts ~13,000).
INSERT_BATCH_ROWS = 2_000

# Each currency's last rate on or before :day: one backward index probe per
# currency (see "THE RATE FOR A DAY" above for why not DISTINCT ON).
RATES_ON_SQL = text(
    """
SELECT q.quote, r.day, r.rate
FROM unnest(CAST(:quotes AS text[])) AS q(quote)
CROSS JOIN LATERAL (
    SELECT day, rate
    FROM fx_rates
    WHERE fx_rates.quote = q.quote AND day <= :day
    ORDER BY day DESC
    LIMIT 1
) AS r
"""
)


class FxRates:
    """The rates in force on one day: {"USD": 1, "EUR": 0.93171, ...} and the day they were published."""

    def __init__(self, day: date | None, rates: dict[str, Decimal]):
        self.day = day  # the newest publication day used; None = no rates at all
        self.rates = rates  # always contains USD = 1

    def is_stale(self, today: date) -> bool:
        if self.day is None:
            return True
        return (today - self.day).days > settings.fx_stale_days

    def rate(self, currency: str) -> Decimal | None:
        """1 USD = rate × currency; None when we have no rate for it (yet)."""
        return self.rates.get(currency)


async def rates_on(db: AsyncSession, day: date) -> FxRates:
    """The rates in force on `day` (a weekend gets Friday's; before our history: USD only)."""
    rates = {BASE_CURRENCY: Decimal(1)}
    newest = None
    rows = await db.execute(RATES_ON_SQL, {"day": day, "quotes": list(QUOTE_CURRENCIES)})
    for quote, published, rate in rows.all():
        rates[quote] = rate
        if newest is None or published > newest:
            newest = published
    return FxRates(newest, rates)


async def newest_day(db: AsyncSession) -> date | None:
    return await db.scalar(select(func.max(FxRate.day)))


async def refresh_rates(db: AsyncSession, client: FrankfurterClient, today: date) -> int:
    """
    Fetch the days we don't have yet; returns how many (currency, day)
    rows were added. Upsert, so a run that overlaps another changes nothing.
    """
    newest = await newest_day(db)
    if newest is None:
        start = settings.fx_history_start
    else:
        start = newest + timedelta(days=1)
    if start > today:
        return 0
    by_day = await client.rates(start, QUOTE_CURRENCIES)
    rows = []
    for day in sorted(by_day):
        for quote, rate in by_day[day].items():
            rows.append({"quote": quote, "day": day, "rate": rate})
    added = 0
    for first in range(0, len(rows), INSERT_BATCH_ROWS):
        batch = rows[first:first + INSERT_BATCH_ROWS]
        statement = insert(FxRate).values(batch)
        # The ECB doesn't revise published rates; if it ever did, take the new one.
        statement = statement.on_conflict_do_update(
            index_elements=[FxRate.quote, FxRate.day],
            set_={"rate": statement.excluded.rate, "fetched_at": func.now()},
            where=FxRate.rate != statement.excluded.rate,
        ).returning(FxRate.quote)
        result = await db.execute(statement)
        added = added + len(result.all())
    await db.commit()
    return added


class RateTimeline:
    """
    One currency's published rates, loaded ONCE, in order; rate_on(day) =
    the last one on or before the day (binary search). For many lookups:
    the portfolio's 10,000 transactions, the history's 366 points.

        Found measuring Phase 6B: a LATERAL probe per transaction (6A's
        lesson, applied once too often) cost 0.007 ms × 10,000 = 72 ms.
        Reading the currency's ~4,200 rows since 2010 is one index range
        scan; the lookups then happen in memory.
    """

    def __init__(self, days: list[date], rates: list[Decimal], fixed: Decimal | None = None):
        self.days = days
        self.rates = rates
        self.fixed = fixed  # USD: always 1, nothing loaded

    def rate_on(self, day: date) -> Decimal | None:
        if self.fixed is not None:
            return self.fixed
        index = bisect.bisect_right(self.days, day) - 1
        if index < 0:
            return None
        return self.rates[index]

    @property
    def is_empty(self) -> bool:
        return self.fixed is None and not self.days


async def rate_timeline(db: AsyncSession, currency: str, first: date, last: date) -> RateTimeline:
    """`currency`'s rates in force from `first` to `last` (the one in force on `first` may be older)."""
    if currency == BASE_CURRENCY:
        return RateTimeline([], [], fixed=Decimal(1))
    older = await db.scalar(select(func.max(FxRate.day)).where(FxRate.quote == currency, FxRate.day <= first))
    rows = await db.execute(
        select(FxRate.day, FxRate.rate)
        .where(FxRate.quote == currency, FxRate.day >= (older or first), FxRate.day <= last)
        .order_by(FxRate.day)
    )
    days = []
    rates = []
    for day, rate in rows.all():
        days.append(day)
        rates.append(rate)
    return RateTimeline(days, rates)
