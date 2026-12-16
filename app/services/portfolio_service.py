"""
PortfolioService: one person's ledger, and the positions computed from it
(Phase 6B).

    transactions(...)         the ledger, newest first, a page at a time
    create(id, data)          idempotent: the same id + the same content = the same transaction
    update(id, changes)       amount, price, fee, currency, time, note
    delete(id)                soft delete; idempotent
    import_holdings(items)    the phone's holdings, once, at first sign-in (each becomes a BUY)
    report(currency)          positions, cost basis, realized / unrealized P/L, in one currency

ONE WRITER PER PERSON (see app/models/portfolio.py): every write starts by
upserting the person's `portfolios` row, which locks it and bumps the
version. Two phones selling the same Bitcoin at the same instant are
SERIALIZED: the second one waits, then sees the first sale in the ledger
and gets 409 INSUFFICIENT_BALANCE. Without the lock both would check
"1.5 BTC held, selling 1: fine" against a ledger without the other's sale,
and both would commit (tests/test_portfolio.py makes that race happen on
purpose).

THE BALANCE CHECK replays the coin's whole ledger after the change
(app/domain/ledger.py): a sale, but also an edit or a delete, may make an
EARLIER moment negative. A new BUY can't, so it skips the check.

CONVERTING TO THE REPORT CURRENCY: each transaction's money is converted
with ITS OWN day's rates (the historical rate), and the current value with
today's. For a transaction in currency X with `usd_rate` r_X on `rate_date`
d, shown in currency C:

    X == C          factor 1, exactly what was typed (a euro buy shown in euros)
    C == USD        1 / r_X
    otherwise       r_C(d) / r_X     (r_C(d): C's rate on or before d, from fx_rates)

so a European who paid 40,000 EUR sees a cost of 40,000 EUR, not a number
that moves with the dollar every day.
"""

import logging
import uuid
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, localcontext

from sqlalchemy import func, select, text, tuple_
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core import clock
from app.core.config import settings
from app.core.exceptions import (
    BusinessRuleError,
    FxRateUnavailableError,
    InsufficientBalanceError,
    NotFoundError,
    PortfolioFullError,
    TransactionIdTakenError,
)
from app.domain.ledger import Entry, Oversold, Position, PositionValue, check_balances, replay, value_position
from app.domain.money import MONEY_CONTEXT
from app.models import Coin, User
from app.models.portfolio import BUY, INFLOW_TYPES, Portfolio, PortfolioTransaction
from app.services.fx import BASE_CURRENCY, rate_timeline, rates_on
from app.services.market_view import MarketView, market_view, with_staleness

logger = logging.getLogger(__name__)

SKIP_UNKNOWN_COIN = "UNKNOWN_COIN"
SKIP_ID_TAKEN = "ID_TAKEN"
SKIP_FULL = "PORTFOLIO_FULL"
SKIP_NO_RATE = "FX_RATE_UNAVAILABLE"
SKIP_TOO_OLD = "TOO_OLD"

# What a create compares to decide "the same transaction, sent again".
CONTENT_FIELDS = ("coin_id", "type", "amount", "price", "fee", "currency", "executed_at", "note")

# Every live transaction of one person: the columns the arithmetic needs.
# The report currency's rate of each one's rate_date comes from a
# RateTimeline loaded once (app/services/fx.py says why not a probe per row).
LEDGER_SQL = text(
    """
SELECT id, coin_id, type, amount, price, fee, currency, usd_rate, rate_date, executed_at
FROM portfolio_transactions
WHERE user_id = :user_id AND deleted_at IS NULL
"""
)


@dataclass
class TransactionData:
    """A transaction as the phone describes it (validated by the schema)."""

    coin_id: str
    type: str
    amount: Decimal
    price: Decimal
    fee: Decimal
    currency: str
    executed_at: datetime
    note: str | None = None


@dataclass
class HoldingImport:
    id: uuid.UUID
    coin_id: str
    amount: Decimal
    buy_price: Decimal
    currency: str
    added_at: datetime | None


@dataclass
class ImportResult:
    imported: int
    already_there: int
    skipped: list[tuple[str, str]]  # (id, reason)


@dataclass
class PositionReport:
    position: Position
    value: PositionValue
    quote: dict | None  # the live quote (USD), with "stale"


@dataclass
class PortfolioReport:
    currency: str
    rate: Decimal  # 1 USD = rate × currency, today
    rate_date: date | None
    positions: list[PositionReport]
    as_of: datetime


class PortfolioService:
    def __init__(self, db: AsyncSession, user: User, view: MarketView = market_view):
        self.db = db
        self.user = user
        # A plain copy: some writes roll back (a retried create, an empty
        # edit), which EXPIRES every ORM object in the session, the user
        # included, and reading user.id afterwards would try to reload it.
        self.user_id = user.id
        self.view = view

    # ------------------------------------------------------------------ the ledger

    async def transactions(
        self, coin_id: str | None, limit: int, after: tuple[datetime, uuid.UUID] | None
    ) -> tuple[list[PortfolioTransaction], tuple[datetime, uuid.UUID] | None]:
        """
        Newest first. KEYSET pagination: the next page starts after the last
        row's (executed_at, id), so a transaction added while you scroll
        doesn't shift every page by one (as OFFSET would).
        """
        statement = select(PortfolioTransaction).where(
            PortfolioTransaction.user_id == self.user_id, PortfolioTransaction.deleted_at.is_(None)
        )
        if coin_id is not None:
            statement = statement.where(PortfolioTransaction.coin_id == coin_id)
        if after is not None:
            # Row comparison: (executed_at, id) < (:at, :id), served by the list index.
            statement = statement.where(
                tuple_(PortfolioTransaction.executed_at, PortfolioTransaction.id) < tuple_(after[0], after[1])
            )
        statement = statement.order_by(PortfolioTransaction.executed_at.desc(), PortfolioTransaction.id.desc())
        rows = list((await self.db.execute(statement.limit(limit + 1))).scalars())
        next_after = None
        if len(rows) > limit:
            rows = rows[:limit]
            next_after = (rows[-1].executed_at, rows[-1].id)
        return rows, next_after

    async def get(self, transaction_id: uuid.UUID) -> PortfolioTransaction:
        transaction = await self._mine(transaction_id)
        if transaction is None or transaction.deleted_at is not None:
            raise NotFoundError("No such transaction.")
        return transaction

    async def create(self, transaction_id: uuid.UUID, data: TransactionData) -> tuple[PortfolioTransaction, bool]:
        """Returns (the transaction, True when it was created now)."""
        await self._lock()
        existing = await self.db.get(PortfolioTransaction, transaction_id)
        if existing is not None:
            if existing.user_id == self.user_id and existing.deleted_at is None and same_content(existing, data):
                # A retry of a create that already succeeded: the same answer, no new row.
                await self.db.rollback()  # undo the version bump: nothing changed
                return await self.get(transaction_id), False
            raise TransactionIdTakenError(
                "That id already names another transaction. Make a new id for a new transaction."
            )
        await self._require_coin(data.coin_id)
        self._check_time(data.executed_at)
        count = await self.db.scalar(
            select(func.count()).select_from(PortfolioTransaction).where(
                PortfolioTransaction.user_id == self.user_id, PortfolioTransaction.deleted_at.is_(None)
            )
        )
        if count >= settings.portfolio_max_transactions:
            raise PortfolioFullError(
                f"Your portfolio has the most transactions allowed ({settings.portfolio_max_transactions})."
            )
        usd_rate, rate_date = await self._rate_for(data.currency, data.executed_at)
        now = clock.utc_now()
        transaction = PortfolioTransaction(
            id=transaction_id,
            user_id=self.user_id,
            coin_id=data.coin_id,
            type=data.type,
            amount=data.amount,
            price=data.price,
            fee=data.fee,
            currency=data.currency,
            usd_rate=usd_rate,
            rate_date=rate_date,
            executed_at=data.executed_at,
            note=data.note,
            created_at=now,
            updated_at=now,
        )
        self.db.add(transaction)
        await self.db.flush()
        if data.type not in INFLOW_TYPES:
            await self._check_balance(data.coin_id)
        await self.db.commit()
        return transaction, True

    async def update(self, transaction_id: uuid.UUID, changes: dict) -> PortfolioTransaction:
        """
        `changes`: only the fields the phone sent (amount, price, fee,
        currency, executed_at, note). The type and the coin can't change: a
        "sale" that becomes a "buy" is a different transaction (delete it,
        create the other).
        """
        await self._lock()
        transaction = await self.get(transaction_id)
        if not changes:
            await self.db.rollback()
            return await self.get(transaction_id)
        if "executed_at" in changes:
            self._check_time(changes["executed_at"])
        for name, value in changes.items():
            setattr(transaction, name, value)
        if "currency" in changes or "executed_at" in changes:
            transaction.usd_rate, transaction.rate_date = await self._rate_for(
                transaction.currency, transaction.executed_at
            )
        transaction.updated_at = clock.utc_now()
        await self.db.flush()
        # Any edit can break an earlier moment: less bought, more sold, a
        # buy moved after the sale that needed it.
        await self._check_balance(transaction.coin_id)
        await self.db.commit()
        return await self.get(transaction_id)

    async def delete(self, transaction_id: uuid.UUID) -> None:
        """Idempotent: deleting a deleted transaction is fine; an unknown id is a 404."""
        await self._lock()
        transaction = await self._mine(transaction_id)
        if transaction is None:
            raise NotFoundError("No such transaction.")
        if transaction.deleted_at is not None:
            await self.db.rollback()
            return
        now = clock.utc_now()
        transaction.deleted_at = now
        transaction.updated_at = now
        await self.db.flush()
        if transaction.type in INFLOW_TYPES:
            # Removing coins that came in: a later sale may have needed them.
            await self._check_balance(transaction.coin_id)
        await self.db.commit()

    async def import_holdings(self, items: list[HoldingImport]) -> ImportResult:
        """
        At first sign-in the phone uploads its holdings ("0.5 BTC at 40,000")
        and each becomes a BUY with the phone's own id. Safe to repeat: an id
        already in YOUR ledger counts as `alreadyThere`, even if you edited
        or deleted it since (a re-run must not undo that). Problems skip one
        holding, not the import.
        """
        await self._lock()
        skipped: list[tuple[str, str]] = []
        unique: list[HoldingImport] = []
        seen: set[uuid.UUID] = set()
        for item in items:
            if item.id not in seen:
                seen.add(item.id)
                unique.append(item)
        owners = {}
        if unique:
            rows = await self.db.execute(
                select(PortfolioTransaction.id, PortfolioTransaction.user_id).where(
                    PortfolioTransaction.id.in_([item.id for item in unique])
                )
            )
            for found_id, owner in rows.all():
                owners[found_id] = owner
        known_coins = await self._existing_coins([item.coin_id for item in unique])
        room = settings.portfolio_max_transactions - await self.db.scalar(
            select(func.count()).select_from(PortfolioTransaction).where(
                PortfolioTransaction.user_id == self.user_id, PortfolioTransaction.deleted_at.is_(None)
            )
        )
        now = clock.utc_now()
        latest_allowed = now
        rates_by_day: dict[date, object] = {}
        already_there = 0
        new_rows = []
        for item in unique:
            if item.id in owners:
                if owners[item.id] == self.user_id:
                    already_there = already_there + 1
                else:
                    skipped.append((str(item.id), SKIP_ID_TAKEN))
                continue
            if item.coin_id not in known_coins:
                skipped.append((str(item.id), SKIP_UNKNOWN_COIN))
                continue
            executed_at = item.added_at
            if executed_at is None or executed_at > latest_allowed:
                executed_at = now  # a phone clock in the future: it was added "now"
            if executed_at.date() < settings.fx_history_start:
                skipped.append((str(item.id), SKIP_TOO_OLD))
                continue
            if item.currency == BASE_CURRENCY:
                usd_rate, rate_date = Decimal(1), executed_at.date()
            else:
                day = executed_at.date()
                rates = rates_by_day.get(day)
                if rates is None:
                    rates = await rates_on(self.db, day)
                    rates_by_day[day] = rates
                usd_rate = rates.rate(item.currency)
                rate_date = rates.day
                if usd_rate is None:
                    skipped.append((str(item.id), SKIP_NO_RATE))
                    continue
            if len(new_rows) >= room:
                skipped.append((str(item.id), SKIP_FULL))
                continue
            new_rows.append({
                "id": item.id, "user_id": self.user_id, "coin_id": item.coin_id, "type": BUY,
                "amount": item.amount, "price": item.buy_price, "fee": Decimal(0), "currency": item.currency,
                "usd_rate": usd_rate, "rate_date": rate_date, "executed_at": executed_at, "note": None,
                "created_at": now, "updated_at": now,
            })
        if new_rows:
            await self.db.execute(insert(PortfolioTransaction).values(new_rows))
        # Only buys were added: no moment can go negative, no balance check needed.
        await self.db.commit()
        return ImportResult(imported=len(new_rows), already_there=already_there, skipped=skipped)

    # ------------------------------------------------------------------ positions

    async def report(self, currency: str) -> PortfolioReport:
        today_rates = await rates_on(self.db, clock.utc_now().date())
        rate_now = today_rates.rate(currency)
        if rate_now is None:
            raise FxRateUnavailableError(f"No {currency} exchange rate has been loaded yet. Try USD, or later.")
        entries = await self.ledger_in(currency)
        try:
            positions = replay(entries)
        except Oversold:
            # Every write checks this, so it means a bug or a hand-edited row.
            logger.exception("A stored ledger goes below zero (user %s)", self.user_id)
            raise
        catalogue = await self.view.catalogue(self.db)
        live = await self.view.live()
        now = clock.utc_now()
        reports = []
        with localcontext(MONEY_CONTEXT):
            for coin_id, position in positions.items():
                quote = self.view.quote_for(coin_id, catalogue, live)
                price = None
                change = None
                if quote is not None:
                    quote, _ = with_staleness(quote, now)
                    price = Decimal(quote["price"]) * rate_now
                    if quote.get("change24hPct") is not None:
                        # A percentage may arrive as a JSON number: str() first,
                        # or Decimal(2.41) is 2.41000000000000014210854715...
                        change = Decimal(str(quote["change24hPct"]))
                reports.append(PositionReport(position, value_position(position, price, change), quote))
        reports.sort(key=report_order)
        return PortfolioReport(currency, rate_now, today_rates.day if currency != BASE_CURRENCY else None, reports, now)

    async def ledger_in(self, currency: str) -> list[Entry]:
        """Every live transaction, its money converted into `currency` (see the module docstring)."""
        rows = (await self.db.execute(LEDGER_SQL, {"user_id": self.user_id})).all()
        timeline = None
        if currency != BASE_CURRENCY:
            days = [row.rate_date for row in rows if row.currency != currency]
            if days:
                timeline = await rate_timeline(self.db, currency, min(days), max(days))
        entries = []
        with localcontext(MONEY_CONTEXT):
            for row in rows:
                if row.currency == currency:
                    factor = Decimal(1)
                elif currency == BASE_CURRENCY:
                    factor = 1 / row.usd_rate
                else:
                    report_rate = timeline.rate_on(row.rate_date)
                    if report_rate is None:
                        raise FxRateUnavailableError(
                            f"No {currency} exchange rate for {row.executed_at.date().isoformat()} has been loaded yet."
                        )
                    factor = report_rate / row.usd_rate
                entries.append(Entry(
                    str(row.id), row.coin_id, row.type, row.amount, row.price, row.fee, row.executed_at, factor
                ))
        return entries

    # ------------------------------------------------------------------ helpers

    async def _lock(self) -> int:
        """Lock this person's ledger and bump its version (see app/models/portfolio.py). Returns the new version."""
        now = clock.utc_now()
        statement = insert(Portfolio).values(user_id=self.user_id, version=1, updated_at=now)
        statement = statement.on_conflict_do_update(
            index_elements=[Portfolio.user_id],
            set_={"version": Portfolio.version + 1, "updated_at": now},
        ).returning(Portfolio.version)
        return await self.db.scalar(statement)

    async def _mine(self, transaction_id: uuid.UUID) -> PortfolioTransaction | None:
        """The transaction if it's this person's (deleted or not). Someone else's id looks unknown: no leak."""
        return await self.db.scalar(
            select(PortfolioTransaction)
            .where(PortfolioTransaction.id == transaction_id, PortfolioTransaction.user_id == self.user_id)
            .execution_options(populate_existing=True)
        )

    async def _check_balance(self, coin_id: str) -> None:
        rows = await self.db.execute(
            select(
                PortfolioTransaction.id, PortfolioTransaction.type, PortfolioTransaction.amount,
                PortfolioTransaction.executed_at,
            ).where(
                PortfolioTransaction.user_id == self.user_id,
                PortfolioTransaction.coin_id == coin_id,
                PortfolioTransaction.deleted_at.is_(None),
            )
        )
        entries = []
        for row_id, kind, amount, executed_at in rows.all():
            entries.append(Entry(str(row_id), coin_id, kind, amount, Decimal(0), Decimal(0), executed_at))
        try:
            check_balances(entries)
        except Oversold as error:
            raise InsufficientBalanceError(
                f"Not enough {coin_id}: on {error.executed_at.isoformat()} you would sell {error.selling} "
                f"while holding {error.held} (short by {error.short_by})."
            ) from None

    async def _rate_for(self, currency: str, executed_at: datetime) -> tuple[Decimal, date]:
        """The transaction's usd_rate and the day it's from (USD: 1, that day)."""
        day = executed_at.astimezone(UTC).date()
        if currency == BASE_CURRENCY:
            return Decimal(1), day
        rates = await rates_on(self.db, day)
        rate = rates.rate(currency)
        if rate is None:
            raise FxRateUnavailableError(f"No {currency} exchange rate for {day.isoformat()} has been loaded yet.")
        return rate, rates.day

    def _check_time(self, executed_at: datetime) -> None:
        latest = clock.utc_now() + timedelta(seconds=settings.portfolio_clock_skew_seconds)
        if executed_at > latest:
            raise BusinessRuleError("A transaction can't be in the future.")
        if executed_at.astimezone(UTC).date() < settings.fx_history_start:
            raise BusinessRuleError(
                f"A transaction can't be older than {settings.fx_history_start.isoformat()}: there was no market before."
            )

    async def _require_coin(self, coin_id: str) -> None:
        exists = await self.db.scalar(select(func.count()).select_from(Coin).where(Coin.id == coin_id))
        if not exists:
            raise NotFoundError(f"No coin with the id '{coin_id}'.")

    async def _existing_coins(self, coin_ids: list[str]) -> set[str]:
        if not coin_ids:
            return set()
        rows = await self.db.execute(select(Coin.id).where(Coin.id.in_(set(coin_ids))))
        return set(rows.scalars())


def same_content(transaction: PortfolioTransaction, data: TransactionData) -> bool:
    for name in CONTENT_FIELDS:
        if getattr(transaction, name) != getattr(data, name):
            return False
    return True


def report_order(report: PositionReport) -> tuple:
    """Open positions by value (largest first; no price: after them), then closed ones, by coin id."""
    if report.position.amount == 0:
        return (2, Decimal(0), report.position.coin_id)
    if report.value.value is None:
        return (1, Decimal(0), report.position.coin_id)
    return (0, -report.value.value, report.position.coin_id)


# --------------------------------------------------------------------------- provisional rates

# Recent non-dollar transactions whose rate is older than a rate now known for
# their day (a euro buy entered at 10:00 got yesterday's rate; today's is in).
PROVISIONAL_SQL = """
SELECT t.id, t.user_id, r.day, r.rate
FROM portfolio_transactions AS t
CROSS JOIN LATERAL (
    SELECT day, rate FROM fx_rates
    WHERE fx_rates.quote = t.currency AND fx_rates.day <= CAST(t.executed_at AT TIME ZONE 'UTC' AS date)
    ORDER BY fx_rates.day DESC
    LIMIT 1
) AS r
WHERE t.deleted_at IS NULL AND t.currency <> 'USD' AND t.executed_at >= :since
  AND r.day > t.rate_date
"""


async def refix_provisional_rates(db: AsyncSession, now: datetime) -> int:
    """
    Give provisional transactions their day's final rate (the worker calls
    this after each FX refresh). Returns how many changed.

    LOCK ORDER: the people's `portfolios` rows FIRST (the order every user
    write takes them in), then the transactions. Updating transactions first
    and then bumping versions would deadlock against a phone that holds its
    portfolio lock and is editing one of those transactions.
    """
    since = now - timedelta(days=settings.portfolio_refix_days)
    candidates = await db.execute(text(PROVISIONAL_SQL), {"since": since})
    users = sorted({row.user_id for row in candidates.all()})
    if not users:
        return 0
    # Lock (in a fixed order) and bump: cached histories of these people are rebuilt.
    await db.execute(
        text(
            "UPDATE portfolios SET version = version + 1, updated_at = :now "
            "WHERE user_id IN (SELECT user_id FROM portfolios WHERE user_id = ANY(:users) ORDER BY user_id FOR UPDATE)"
        ),
        {"now": now, "users": users},
    )
    # Recomputed under the locks: a phone may have edited one in between.
    changed = await db.execute(
        text(
            "WITH c AS (" + PROVISIONAL_SQL + " AND t.user_id = ANY(:users)) "
            "UPDATE portfolio_transactions AS t SET usd_rate = c.rate, rate_date = c.day, updated_at = :now "
            "FROM c WHERE t.id = c.id RETURNING t.id"
        ),
        {"since": since, "users": users, "now": now},
    )
    count = len(changed.all())
    await db.commit()
    return count
