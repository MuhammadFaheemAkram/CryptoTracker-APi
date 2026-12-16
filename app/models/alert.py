"""
Price alerts and the notifications they make (Phase 7A).

    price_alerts    "tell me when Bitcoin goes above €65,000"
    notifications   "Bitcoin is above €65,000" (one row per firing), the
                    in-app list, AND the push outbox (Phase 7B, below)

THE FOUR KINDS
    PRICE_ABOVE   fires when the price reaches target_price or more (in `currency`)
    PRICE_BELOW   fires when the price reaches target_price or less
    CHANGE_UP     fires when the 24 h change reaches +target_pct % or more
    CHANGE_DOWN   fires when the 24 h change reaches -target_pct % or less
A price is compared in the alert's OWN currency: USD price × today's rate
(Phase 6A's rates). "Above €65,000" means euros, even when the dollar moves.

STATUS AND "ARMED"
    status ACTIVE     the person wants it; the engine watches it
           PAUSED     kept, not watched (the person paused it)
           TRIGGERED  a one-time alert that has fired: done, until edited
    armed  true       its condition isn't met yet: the next price that meets
                      it fires it
           false      a REPEATING alert that just fired: it waits until the
                      price moves back past the line by a margin (0.5 % of
                      the price, 1 point of a percentage) and is then armed
                      again. Without that margin, a price wobbling on 65,000
                      (64,999 / 65,001 / 64,998 ...) would notify every second.
A one-time alert is never ACTIVE and unarmed (a CHECK says so).

VERSION: WHY EVERY CHANGE BUMPS IT
The ingester keeps every armed alert in memory and decides "fire" there,
microseconds after a price arrives. The database decides whether that's
still TRUE: the firing UPDATE only matches `WHERE version = <the version the
engine saw> AND status = 'ACTIVE' AND armed`. If the person edited, paused
or deleted the alert meanwhile, nothing matches and nothing fires. So an
alert fires at most once per arming, however many ingesters, retries or
stale copies there are (app/ingester/alert_store.py).

THE ID IS MADE ON THE PHONE (as transactions, Phase 6B): a retried create
can't make two alerts.

THE NOTIFICATION IS THE PUSH OUTBOX (Phase 7B)
The statement that fires an alert also inserts its notification, with
push_state = 'PENDING'. So "fired" and "to be pushed" are committed
together: there's no moment where an alert fired but nobody will push it
(the ingester crashing right after), or a push goes out for a firing that
was rolled back. The worker then moves each row along:

    PENDING  --worker claims-->  SENDING  --FCM answered-->  SENT     (a device accepted it)
                                    |                        SKIPPED  (no device with a push token)
                                    |                        FAILED   (every device refused, or 5 attempts)
                                    +--temporary error--> PENDING again, later (push_next_at)
    PENDING / SENDING older than 10 minutes -----------> EXPIRED (a price alert that late misleads)

push_next_at: when the worker's sweeper may take the row. For PENDING, a
few seconds after it was made (the job the ingester queued normally takes
it first) or the retry time; for SENDING, when the claim (a lease) runs
out, so a worker that died mid-send doesn't hold the row forever. A row
taken again after a lost lease may be pushed twice: the push's collapse
key (the notification id) makes the phone REPLACE the first one, so the
person still sees one notification.

WHY notifications.alert_id IS "SET NULL"
Deleting an alert mustn't delete the history of what it told you. The
notification keeps its own copy of what it said (title, body, data).
"""

import uuid
from datetime import datetime
from decimal import Decimal

from sqlalchemy import BigInteger, Boolean, CheckConstraint, DateTime, ForeignKey, Index, Integer, Numeric, String, Text, Uuid, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.models.account_data import CURRENCIES, sql_list
from app.models.base import Base, Money


PRICE_ABOVE = "PRICE_ABOVE"
PRICE_BELOW = "PRICE_BELOW"
CHANGE_UP = "CHANGE_UP"
CHANGE_DOWN = "CHANGE_DOWN"
ALERT_KINDS = (PRICE_ABOVE, PRICE_BELOW, CHANGE_UP, CHANGE_DOWN)
PRICE_KINDS = (PRICE_ABOVE, PRICE_BELOW)
CHANGE_KINDS = (CHANGE_UP, CHANGE_DOWN)
# The kinds that fire when the value goes UP to the target.
RISING_KINDS = (PRICE_ABOVE, CHANGE_UP)

ACTIVE = "ACTIVE"
PAUSED = "PAUSED"
TRIGGERED = "TRIGGERED"
ALERT_STATUSES = (ACTIVE, PAUSED, TRIGGERED)

NOTIFICATION_ALERT = "PRICE_ALERT"

# A notification's push (Phase 7B), see the top.
PUSH_PENDING = "PENDING"
PUSH_SENDING = "SENDING"
PUSH_SENT = "SENT"
PUSH_SKIPPED = "SKIPPED"
PUSH_FAILED = "FAILED"
PUSH_EXPIRED = "EXPIRED"
PUSH_STATES = (PUSH_PENDING, PUSH_SENDING, PUSH_SENT, PUSH_SKIPPED, PUSH_FAILED, PUSH_EXPIRED)


class PriceAlert(Base):
    __tablename__ = "price_alerts"
    __table_args__ = (
        CheckConstraint(f"kind IN ({sql_list(ALERT_KINDS)})", name="kind_known"),
        CheckConstraint(f"status IN ({sql_list(ALERT_STATUSES)})", name="status_known"),
        CheckConstraint(f"currency IS NULL OR currency IN ({sql_list(CURRENCIES)})", name="currency_known"),
        # A price alert has a price and a currency, and no percentage; a
        # change alert the opposite. The API checks it too; this is the floor.
        CheckConstraint(
            f"(kind IN ({sql_list(PRICE_KINDS)}) AND target_price > 0 AND currency IS NOT NULL AND target_pct IS NULL)"
            f" OR (kind IN ({sql_list(CHANGE_KINDS)}) AND target_pct > 0 AND target_price IS NULL AND currency IS NULL)",
            name="target_matches_kind",
        ),
        CheckConstraint("armed OR repeat OR status <> 'ACTIVE'", name="one_time_active_is_armed"),
        # Your alerts, newest first.
        Index("ix_price_alerts_user", "user_id", text("created_at DESC")),
        # The ingester's "what changed since?" every second.
        Index("ix_price_alerts_updated", "updated_at"),
        # The ingester's full load, page by page in id order: only what it
        # watches. On (id), not (coin_id): the pages walk this index, so a
        # page reads 5,000 entries, never the whole table (measured in Phase 7A).
        Index("ix_price_alerts_active", "id", postgresql_where=text("status = 'ACTIVE'")),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)  # made on the phone
    user_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("users.id", ondelete="CASCADE"))
    coin_id: Mapped[str] = mapped_column(ForeignKey("coins.id", ondelete="RESTRICT"))
    kind: Mapped[str] = mapped_column(String(16))
    target_price: Mapped[Decimal | None] = mapped_column(Money)  # in `currency`
    currency: Mapped[str | None] = mapped_column(String(3))
    # A percentage, always positive (the kind says which way): 5 = 5 %.
    target_pct: Mapped[Decimal | None] = mapped_column(Numeric(7, 2))
    repeat: Mapped[bool] = mapped_column(Boolean)
    status: Mapped[str] = mapped_column(String(16))
    armed: Mapped[bool] = mapped_column(Boolean)
    version: Mapped[int] = mapped_column(BigInteger)
    trigger_count: Mapped[int] = mapped_column(Integer)
    last_triggered_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    # The value that fired it last: a price in `currency`, or a percentage.
    last_triggered_value: Mapped[Decimal | None] = mapped_column(Money)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class Notification(Base):
    __tablename__ = "notifications"
    __table_args__ = (
        # The list, newest first (keyset pagination), and the unread count.
        Index("ix_notifications_user", "user_id", text("created_at DESC"), text("id DESC")),
        Index("ix_notifications_unread", "user_id", postgresql_where=text("read_at IS NULL")),
        CheckConstraint(f"push_state IN ({sql_list(PUSH_STATES)})", name="push_state_known"),
        # The worker's sweeper: only the rows still to push (a handful), never the history.
        Index("ix_notifications_push_due", "push_next_at", postgresql_where=text("push_state IN ('PENDING', 'SENDING')")),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    user_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("users.id", ondelete="CASCADE"))
    alert_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("price_alerts.id", ondelete="SET NULL"))
    coin_id: Mapped[str] = mapped_column(String(64))
    kind: Mapped[str] = mapped_column(String(32))
    title: Mapped[str] = mapped_column(Text)
    body: Mapped[str] = mapped_column(Text)
    # What the apps need to show it their own way, and to open the coin:
    # {"alertKind", "coinId", "value", "target", "currency", "change24hPct", ...}
    data: Mapped[dict] = mapped_column(JSONB)
    # When the price that fired it was true (the exchange's time).
    quoted_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    read_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    # The push (Phase 7B): the outbox's columns (see the top).
    push_state: Mapped[str] = mapped_column(String(16), server_default=PUSH_PENDING)
    push_attempts: Mapped[int] = mapped_column(Integer, server_default="0")
    push_next_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    pushed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))  # when it reached SENT/SKIPPED/FAILED/EXPIRED
    push_note: Mapped[str | None] = mapped_column(String(200))  # "2 of 2 devices", "no devices", an error
