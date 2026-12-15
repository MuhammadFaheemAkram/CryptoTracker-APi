"""
Phase 6A: what belongs to a PERSON (login required), and the rates used to
show their money in their currency.

    watchlist_items   the coins you starred, in YOUR order
    user_settings     your currency and appearance, the same on every phone
    fx_rates          ECB reference rates, one row per currency per business day

WATCHLIST: (user_id, coin_id) is the primary key, so starring the same coin
twice can't make two rows: "star" is idempotent by construction. `position`
is a fractional sort key (app/domain/fractional_index.py) in COLLATE "C"
(byte order, the same as Python's string order).

SETTINGS: one row per user, the user id IS the primary key. No row yet =
the defaults (USD, SYSTEM): nothing to create at sign-up, nothing to
backfill for the accounts that already exist.

    WHAT SYNCS AND WHAT DOESN'T. A setting that should follow you to a new
    phone is an ACCOUNT setting (here); one that describes THIS phone stays
    on the phone. The currency is yours. The tick interval (1 s / 2 s / 5 s /
    Paused) is the device's: a phone on mobile data wants Paused while the
    tablet on Wi-Fi wants 1 s. Appearance syncs because the approved plan
    says so (docs/ROADMAP.md, Phase 6), although RoamReady kept it per
    device: it is the one debatable choice, and the apps may keep a local
    override.

FX RATES: "1 USD = 0.93171 EUR on 2026-12-15". The ECB publishes once per
business day (around 16:00 Frankfurt time); weekends and TARGET holidays
have NO row. The rate for a day is therefore "the last published rate on or
before that day" (Friday's rate on Sunday): per currency, one backward
lookup in the primary key (quote, day). (Not DISTINCT ON: see app/services/fx.py.)
"""

import uuid
from datetime import date, datetime
from decimal import Decimal

from sqlalchemy import CheckConstraint, Date, DateTime, ForeignKey, Index, String, func
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base, Money

# The currencies the apps offer (Settings > Currency). USD is the base: its
# rate is 1 by definition, so it has no rows in fx_rates.
CURRENCIES = ("USD", "EUR", "GBP", "JPY")
QUOTE_CURRENCIES = ("EUR", "GBP", "JPY")
APPEARANCES = ("SYSTEM", "LIGHT", "DARK")

DEFAULT_CURRENCY = "USD"
DEFAULT_APPEARANCE = "SYSTEM"


def sql_list(values: tuple[str, ...]) -> str:
    """('USD', 'EUR') -> "'USD', 'EUR'" for a CHECK constraint."""
    quoted = []
    for value in values:
        quoted.append(f"'{value}'")
    return ", ".join(quoted)


class WatchlistItem(Base):
    __tablename__ = "watchlist_items"
    __table_args__ = (
        # "Sara's list in order" is one index range scan, already sorted.
        Index("ix_watchlist_items_user_order", "user_id", "position", "coin_id"),
        CheckConstraint("length(position) BETWEEN 1 AND 64", name="position_length"),
    )

    user_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("users.id", ondelete="CASCADE"), primary_key=True)
    # RESTRICT: coins are never deleted (a delisted coin stays, is_listed = false),
    # so a starred coin can't vanish from under a watchlist.
    coin_id: Mapped[str] = mapped_column(ForeignKey("coins.id", ondelete="RESTRICT"), primary_key=True)
    position: Mapped[str] = mapped_column(String(64, collation="C"))
    # When it was starred: from the phone on import (its local star's date), else now.
    added_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class UserSettings(Base):
    __tablename__ = "user_settings"
    __table_args__ = (
        CheckConstraint(f"currency IN ({sql_list(CURRENCIES)})", name="currency_known"),
        CheckConstraint(f"appearance IN ({sql_list(APPEARANCES)})", name="appearance_known"),
    )
    __mapper_args__ = {"eager_defaults": True}

    user_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("users.id", ondelete="CASCADE"), primary_key=True)
    currency: Mapped[str] = mapped_column(String(3), default=DEFAULT_CURRENCY, server_default=DEFAULT_CURRENCY)
    appearance: Mapped[str] = mapped_column(String(10), default=DEFAULT_APPEARANCE, server_default=DEFAULT_APPEARANCE)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )


class FxRate(Base):
    __tablename__ = "fx_rates"
    __table_args__ = (
        CheckConstraint(f"quote IN ({sql_list(QUOTE_CURRENCIES)})", name="quote_known"),
        CheckConstraint("rate > 0", name="rate_positive"),
    )

    # (quote, day): "EUR's rate on or before 2026-12-13" walks this index
    # backwards from the day and stops at the first row.
    quote: Mapped[str] = mapped_column(String(3), primary_key=True)
    day: Mapped[date] = mapped_column(Date, primary_key=True)
    rate: Mapped[Decimal] = mapped_column(Money)  # 1 USD = rate × quote
    fetched_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
