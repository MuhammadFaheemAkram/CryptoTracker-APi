"""
Phase 6B: the portfolio as a LEDGER: every buy, sell and transfer you made,
never a running total.

    portfolios               one row per person with a ledger: the lock, and a version
    portfolio_transactions   BUY / SELL / TRANSFER_IN, with fee, currency and time

WHY A LEDGER, NOT "HOLDINGS"? Both apps store holdings: "0.5 BTC bought at
40,000". That can't express a sale, so there is no realized profit, and an
edit silently rewrites history. A ledger stores what HAPPENED; positions,
cost basis and profit are computed from it (app/domain/ledger.py), so they
can never disagree with the history they came from. (Android analogy: the
events are the source of truth, the UI state is derived, as in MVI.)

IDS COME FROM THE PHONE (UUID). A phone that sends "buy 0.5 BTC", times out
and sends it again must not buy twice. The id is made when the person taps
Save, so the retry carries the same id and the server recognises it.

EVERY TRANSACTION KEEPS ITS DAY'S RATE. `usd_rate` is the ECB rate of the
transaction's currency on `rate_date` (1 for USD): "1 USD = 0.92 EUR".
Converting history with TODAY's rate would change what you paid every day;
a cost is a fact of its day. (Accounting calls this the historical rate;
the current value uses today's rate.)

    PROVISIONAL, THEN FINAL (Phase 5's pattern again): a euro purchase
    entered at 10:00 can only get YESTERDAY's rate: the ECB publishes
    today's around 16:00. `rate_date` says which day's rate it has, and when
    the worker loads a newer rate that still falls on or before the
    transaction's day, it replaces it (app/services/fx.py, refix). A
    Saturday purchase keeps Friday's rate for good: that IS the rate in
    force on a Saturday.

SOFT DELETE. A deleted transaction keeps its row with `deleted_at` set:
the id stays spent (a late retry of its create can't resurrect it), and
it's the basis for an undo or a "changes since" sync later. Every read
filters `deleted_at IS NULL`, and the indexes are partial on it.

THE PORTFOLIOS ROW is both the per-person LOCK and the cache VERSION: every
write starts with ONE statement,

    INSERT INTO portfolios ... ON CONFLICT (user_id) DO UPDATE SET version = version + 1

which takes the row lock (a second write of the same person waits here)
and bumps the version that the cached value history is checked against.
A write that fails rolls back, and its bump with it.
"""

import uuid
from datetime import date, datetime
from decimal import Decimal

from sqlalchemy import BigInteger, CheckConstraint, Date, DateTime, ForeignKey, Index, String, Text, Uuid, text
from sqlalchemy.orm import Mapped, mapped_column

from app.models.account_data import CURRENCIES, sql_list
from app.models.base import Base, Money

BUY = "BUY"
SELL = "SELL"
TRANSFER_IN = "TRANSFER_IN"
TRANSACTION_TYPES = (BUY, SELL, TRANSFER_IN)
# Everything except a sale ADDS coins (and opens a FIFO lot).
INFLOW_TYPES = (BUY, TRANSFER_IN)

MAX_NOTE_LENGTH = 500


class Portfolio(Base):
    __tablename__ = "portfolios"

    user_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("users.id", ondelete="CASCADE"), primary_key=True)
    # +1 on every committed write: a cached value history built at an older
    # version is rebuilt.
    version: Mapped[int] = mapped_column(BigInteger)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class PortfolioTransaction(Base):
    __tablename__ = "portfolio_transactions"
    __table_args__ = (
        CheckConstraint(f"type IN ({sql_list(TRANSACTION_TYPES)})", name="type_known"),
        CheckConstraint(f"currency IN ({sql_list(CURRENCIES)})", name="currency_known"),
        CheckConstraint("amount > 0", name="amount_positive"),
        CheckConstraint("price >= 0", name="price_not_negative"),  # 0: an airdrop
        CheckConstraint("fee >= 0", name="fee_not_negative"),
        CheckConstraint("usd_rate > 0", name="usd_rate_positive"),
        CheckConstraint(f"char_length(note) <= {MAX_NOTE_LENGTH}", name="note_length"),
        # One person's ledger in replay order (FIFO): per coin, by time.
        Index(
            "ix_portfolio_transactions_ledger",
            "user_id", "coin_id", "executed_at",
            postgresql_where=text("deleted_at IS NULL"),
        ),
        # The transaction list, newest first (keyset pagination).
        Index(
            "ix_portfolio_transactions_list",
            "user_id", text("executed_at DESC"), text("id DESC"),
            postgresql_where=text("deleted_at IS NULL"),
        ),
        # The worker's "provisional rate" pass: recent non-dollar transactions only.
        Index(
            "ix_portfolio_transactions_recent_fx",
            "executed_at",
            postgresql_where=text("deleted_at IS NULL AND currency <> 'USD'"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)  # made on the phone
    user_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("users.id", ondelete="CASCADE"))
    coin_id: Mapped[str] = mapped_column(ForeignKey("coins.id", ondelete="RESTRICT"))
    type: Mapped[str] = mapped_column(String(16))
    amount: Mapped[Decimal] = mapped_column(Money)  # coins, always positive (the type says which way)
    price: Mapped[Decimal] = mapped_column(Money)  # per coin, in `currency`
    fee: Mapped[Decimal] = mapped_column(Money)  # in `currency`
    currency: Mapped[str] = mapped_column(String(3))
    usd_rate: Mapped[Decimal] = mapped_column(Money)  # 1 USD = usd_rate × currency, on rate_date
    rate_date: Mapped[date] = mapped_column(Date)
    executed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    note: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    deleted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
