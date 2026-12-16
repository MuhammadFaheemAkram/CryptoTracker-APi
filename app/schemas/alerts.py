"""
Phase 7A shapes: price alerts and notifications.

ONE FIELD PER KIND OF TARGET (money is text, percentages are numbers):
    PRICE_ABOVE / PRICE_BELOW   "price": "65000" (text) and "currency": "EUR"
    CHANGE_UP / CHANGE_DOWN     "percent": 5 (a number, always positive: the kind says which way)
A price alert without a price, or with a percent, is a 422 (and the other
way round): one shape can't mean two things.
"""

import uuid
from decimal import ROUND_HALF_EVEN, Decimal
from typing import Annotated, Literal

from pydantic import Field, model_validator

from app.schemas.account import CoinIdText, CurrencyCode, StrictRequest
from app.schemas.common import BoolIn, CamelModel, DecimalText, DecimalTextIn, UtcDateTime

AlertKind = Literal["PRICE_ABOVE", "PRICE_BELOW", "CHANGE_UP", "CHANGE_DOWN"]
AlertStatus = Literal["ACTIVE", "PAUSED", "TRIGGERED"]
# What the phone may set: TRIGGERED is the engine's to set.
SettableStatus = Literal["ACTIVE", "PAUSED"]
# A rise can be any size; a fall of 100 % or more can't happen.
MAX_RISE_PCT = 1_000
MAX_FALL_PCT = 99

# A percentage IN: a JSON number, strictly ("5" as text is a 422, as is NaN),
# and BOUNDED here, before any code touches it (Phase 8B). Schemathesis sent
# {"percent": 5.07e+27}: rounding it to 2 decimals needs 30 digits, more than
# Decimal's 28, so quantize() raised InvalidOperation. Pydantic turns only
# ValueError into a 422; anything else is a 500. The bounds also appear in
# the schema (minimum 0.01, maximum 1000), so the apps can see them: 0.01, not
# "more than 0", because a percentage is kept to 2 decimals (0.001 would
# round to 0.00, and the stateful fuzz caught the schema promising it).
PercentIn = Annotated[float, Field(strict=True, allow_inf_nan=False, ge=0.01, le=MAX_RISE_PCT, examples=[5])]
DEFAULT_NOTIFICATION_PAGE = 30
MAX_NOTIFICATION_PAGE = 100
PRICE_KIND_NAMES = ("PRICE_ABOVE", "PRICE_BELOW")


def percent_value(value: float | None) -> Decimal | None:
    """A JSON number -> a 2-decimal Decimal (via its text: Decimal(float) keeps the binary noise)."""
    if value is None:
        return None
    return Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_EVEN)


def check_percent(kind: str, percent: Decimal | None) -> None:
    if percent is None:
        return
    if percent <= 0:
        raise ValueError("percent must be more than 0 (the kind says up or down)")
    if kind == "CHANGE_DOWN" and percent > MAX_FALL_PCT:
        raise ValueError(f"a fall can be at most {MAX_FALL_PCT}%")
    if percent > MAX_RISE_PCT:
        raise ValueError(f"percent can be at most {MAX_RISE_PCT}")


class AlertCreate(StrictRequest):
    id: uuid.UUID = Field(description="Made on the phone; a retry sends the same id.")
    coin_id: CoinIdText
    kind: AlertKind
    price: DecimalTextIn | None = Field(default=None, description="PRICE_ABOVE / PRICE_BELOW: more than 0.", examples=["65000"])
    currency: CurrencyCode | None = Field(default=None, description="PRICE_*: default, your settings' currency.")
    percent: PercentIn | None = Field(default=None, description="CHANGE_UP / CHANGE_DOWN: 5 = 5 % in 24 h.")
    repeat: BoolIn = Field(default=False, description="Fire again each time the price comes back to the line.")

    @model_validator(mode="after")
    def target_matches_kind(self):
        if self.kind in PRICE_KIND_NAMES:
            if self.price is None:
                raise ValueError(f"{self.kind} needs a price")
            if self.price <= 0:
                raise ValueError("price must be more than 0")
            if self.percent is not None:
                raise ValueError(f"{self.kind} takes a price, not a percent")
        else:
            if self.percent is None:
                raise ValueError(f"{self.kind} needs a percent")
            if self.price is not None or self.currency is not None:
                raise ValueError(f"{self.kind} takes a percent, not a price or currency")
            check_percent(self.kind, percent_value(self.percent))
        return self


class AlertUpdate(StrictRequest):
    """
    Send only what changed. The coin and the kind can't change (delete and
    create instead). A new target, or status ACTIVE, arms the alert again:
    a TRIGGERED one-time alert with a new price is watched again.
    """

    price: DecimalTextIn = Field(default=None)
    currency: CurrencyCode = Field(default=None)
    percent: PercentIn = Field(default=None)
    repeat: BoolIn = Field(default=None)
    status: SettableStatus = Field(default=None)

    @model_validator(mode="after")
    def positive(self):
        if self.price is not None and self.price <= 0:
            raise ValueError("price must be more than 0")
        if self.percent is not None and percent_value(self.percent) <= 0:
            raise ValueError("percent must be more than 0")
        return self


class AlertResponse(CamelModel):
    id: uuid.UUID
    coin_id: str
    kind: AlertKind
    price: DecimalText | None = Field(description="PRICE_* only.")
    currency: CurrencyCode | None = Field(description="PRICE_* only.")
    percent: float | None = Field(description="CHANGE_* only.")
    repeat: bool
    status: AlertStatus
    armed: bool = Field(description="False: a repeating alert that fired and waits for the price to move back.")
    trigger_count: int
    last_triggered_at: UtcDateTime | None
    last_triggered_price: DecimalText | None = Field(description="PRICE_*: the price that fired it, in its currency.")
    last_triggered_pct: float | None = Field(description="CHANGE_*: the 24 h change that fired it.")
    created_at: UtcDateTime
    updated_at: UtcDateTime


class AlertListResponse(CamelModel):
    alerts: list[AlertResponse]
    limit: int = Field(description="The most alerts you may have.")


class NotificationResponse(CamelModel):
    id: uuid.UUID
    kind: Literal["PRICE_ALERT"]
    alert_id: uuid.UUID | None = Field(description="Null once the alert is deleted.")
    coin_id: str
    title: str
    body: str
    data: dict = Field(description="alertKind, coinId, currency, target, targetPct, value, change24hPct, priceUsd.")
    quoted_at: UtcDateTime = Field(description="When the price that fired it was true.")
    created_at: UtcDateTime
    read_at: UtcDateTime | None


class NotificationPageResponse(CamelModel):
    notifications: list[NotificationResponse]
    unread_count: int
    next_cursor: str | None


class ReadAllResponse(CamelModel):
    marked: int
