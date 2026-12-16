"""
Your price alerts and notifications (Phase 7A): the API's side.

The API only WRITES alerts. Watching prices is the ingester's job
(app/ingester/alerts.py): it sees each change within a second, because
every write here bumps `version` and `updated_at`, which it polls.

    create   201, or 200 for a retry with the same id and content (the phone
             made the id), 409 ALERT_ID_TAKEN otherwise
    update   only what changed; a new target or "resume" arms it again
    delete   204, whether or not it existed (idempotent)

ONE WRITER PER PERSON for creates: the user row is locked (FOR UPDATE), so
two phones creating the 50th alert at once can't make 51 (Phase 6A's
watchlist does the same).
"""

import uuid
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal

from sqlalchemy import func, select, tuple_, update

from app.core import clock
from app.core.config import settings
from app.core.exceptions import AlertIdTakenError, AlertsFullError, BusinessRuleError, NotFoundError
from app.models import Coin, User, UserSettings
from app.models.alert import ACTIVE, PAUSED, PRICE_KINDS, TRIGGERED, Notification, PriceAlert
from app.schemas.alerts import check_percent, percent_value


@dataclass(frozen=True)
class AlertData:
    coin_id: str
    kind: str
    price: Decimal | None
    currency: str | None
    percent: Decimal | None
    repeat: bool


class AlertService:
    def __init__(self, db, user: User):
        self.db = db
        # A plain value: a rollback expires the User object (Phase 6B's finding).
        self.user_id = user.id

    async def list(self) -> list[PriceAlert]:
        rows = await self.db.scalars(
            select(PriceAlert)
            .where(PriceAlert.user_id == self.user_id)
            .order_by(PriceAlert.created_at.desc(), PriceAlert.id.desc())
        )
        return list(rows)

    async def get(self, alert_id: uuid.UUID) -> PriceAlert:
        alert = await self._mine(alert_id)
        if alert is None:
            raise NotFoundError("No alert with that id.")
        return alert

    async def create(self, alert_id: uuid.UUID, data: AlertData) -> tuple[PriceAlert, bool]:
        """Returns (the alert, True when it was created now)."""
        await self._lock()
        if data.kind in PRICE_KINDS and data.currency is None:
            data = AlertData(data.coin_id, data.kind, data.price, await self._settings_currency(), None, data.repeat)
        existing = await self.db.get(PriceAlert, alert_id)
        if existing is not None:
            if existing.user_id == self.user_id and same_content(existing, data):
                await self.db.rollback()
                return await self.get(alert_id), False
            raise AlertIdTakenError("That id already names another alert. Make a new id for a new alert.")
        listed = await self.db.scalar(select(Coin.is_listed).where(Coin.id == data.coin_id))
        if not listed:
            raise BusinessRuleError(f"There's no coin '{data.coin_id}' in the market.")
        count = await self.db.scalar(select(func.count()).select_from(PriceAlert).where(PriceAlert.user_id == self.user_id))
        if count >= settings.alerts_max_per_user:
            raise AlertsFullError(f"You have the most alerts allowed ({settings.alerts_max_per_user}). Delete one first.")
        now = clock.utc_now()
        alert = PriceAlert(
            id=alert_id,
            user_id=self.user_id,
            coin_id=data.coin_id,
            kind=data.kind,
            target_price=data.price,
            currency=data.currency,
            target_pct=data.percent,
            repeat=data.repeat,
            status=ACTIVE,
            armed=True,
            version=1,
            trigger_count=0,
            created_at=now,
            updated_at=now,
        )
        self.db.add(alert)
        await self.db.commit()
        return alert, True

    async def update(self, alert_id: uuid.UUID, changes: dict) -> PriceAlert:
        """
        `changes`: only what the phone sent (price, currency, percent, repeat, status).

            a new target (price, currency, percent)  armed again; TRIGGERED -> ACTIVE
            status ACTIVE                            armed again (resume, or re-activate)
            status PAUSED                            not watched
            repeat off while waiting to re-arm       it has fired: TRIGGERED (one-time, done)
        """
        alert = await self._mine(alert_id, for_update=True)
        if alert is None:
            raise NotFoundError("No alert with that id.")
        is_price = alert.kind in PRICE_KINDS
        if is_price and "percent" in changes:
            raise BusinessRuleError(f"{alert.kind} takes a price, not a percent.")
        if not is_price and ("price" in changes or "currency" in changes):
            raise BusinessRuleError(f"{alert.kind} takes a percent, not a price or currency.")

        changed = False
        new_target = False
        if "price" in changes and changes["price"] != alert.target_price:
            alert.target_price = changes["price"]
            new_target = True
        if "currency" in changes and changes["currency"] != alert.currency:
            alert.currency = changes["currency"]
            new_target = True
        if "percent" in changes:
            percent = percent_value(changes["percent"])
            try:
                check_percent(alert.kind, percent)
            except ValueError as error:
                raise BusinessRuleError(str(error).capitalize() + ".") from None
            if percent != alert.target_pct:
                alert.target_pct = percent
                new_target = True
        if new_target:
            changed = True
            alert.armed = True
            if alert.status == TRIGGERED:
                alert.status = ACTIVE
        if "repeat" in changes and changes["repeat"] != alert.repeat:
            changed = True
            alert.repeat = changes["repeat"]
            if not alert.repeat and alert.status == ACTIVE and not alert.armed:
                alert.status = TRIGGERED
        # status ACTIVE for an alert that is already ACTIVE changes nothing,
        # even while it waits to re-arm: "resume" doesn't skip the margin.
        if "status" in changes and changes["status"] != alert.status:
            changed = True
            alert.status = changes["status"]
            if alert.status == ACTIVE:
                alert.armed = True
        if not changed:
            await self.db.rollback()
            return await self.get(alert_id)
        if alert.status == PAUSED:
            alert.armed = True  # resuming starts armed
        alert.version = alert.version + 1
        alert.updated_at = clock.utc_now()
        await self.db.commit()
        return await self.get(alert_id)

    async def delete(self, alert_id: uuid.UUID) -> None:
        alert = await self._mine(alert_id)
        if alert is not None:
            await self.db.delete(alert)
            await self.db.commit()

    async def _lock(self) -> None:
        await self.db.execute(select(User.id).where(User.id == self.user_id).with_for_update())

    async def _mine(self, alert_id: uuid.UUID, for_update: bool = False) -> PriceAlert | None:
        """The alert if it's this person's. Someone else's id looks unknown: no leak."""
        statement = (
            select(PriceAlert)
            .where(PriceAlert.id == alert_id, PriceAlert.user_id == self.user_id)
            .execution_options(populate_existing=True)
        )
        if for_update:
            # The engine may be firing this very alert: the row lock orders
            # the two, and the version tells the loser (alert_store.py).
            statement = statement.with_for_update()
        return await self.db.scalar(statement)

    async def _settings_currency(self) -> str:
        currency = await self.db.scalar(select(UserSettings.currency).where(UserSettings.user_id == self.user_id))
        return currency or "USD"


def same_content(alert: PriceAlert, data: AlertData) -> bool:
    return (
        alert.coin_id == data.coin_id
        and alert.kind == data.kind
        and alert.target_price == data.price
        and alert.currency == data.currency
        and alert.target_pct == data.percent
        and alert.repeat == data.repeat
    )


class NotificationService:
    def __init__(self, db, user: User):
        self.db = db
        self.user_id = user.id

    async def page(self, limit: int, after: tuple[datetime, uuid.UUID] | None) -> tuple[list[Notification], int, bool]:
        """(one page newest first, the unread count, whether there's more)."""
        statement = select(Notification).where(Notification.user_id == self.user_id)
        if after is not None:
            statement = statement.where(tuple_(Notification.created_at, Notification.id) < tuple_(after[0], after[1]))
        statement = statement.order_by(Notification.created_at.desc(), Notification.id.desc()).limit(limit + 1)
        rows = list(await self.db.scalars(statement))
        unread = await self.db.scalar(
            select(func.count()).select_from(Notification).where(
                Notification.user_id == self.user_id, Notification.read_at.is_(None)
            )
        )
        return rows[:limit], unread, len(rows) > limit

    async def mark_read(self, notification_id: uuid.UUID) -> Notification:
        notification = await self.db.scalar(
            select(Notification).where(Notification.id == notification_id, Notification.user_id == self.user_id)
        )
        if notification is None:
            raise NotFoundError("No notification with that id.")
        if notification.read_at is None:
            notification.read_at = clock.utc_now()
            await self.db.commit()
        return notification

    async def mark_all_read(self) -> int:
        result = await self.db.execute(
            update(Notification)
            .where(Notification.user_id == self.user_id, Notification.read_at.is_(None))
            .values(read_at=clock.utc_now())
        )
        await self.db.commit()
        return result.rowcount
