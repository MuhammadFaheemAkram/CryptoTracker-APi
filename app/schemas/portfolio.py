"""
Phase 6B shapes: the ledger, the import of the phone's holdings, positions
and the value history.

MONEY IN: text only (DecimalTextIn): "0.5", never 0.5. The phone made the
number from what the person typed; a JSON number would pass through a
double on the way and arrive as 0.49999999999999994.

TIMES IN: with a zone, always (AwareDatetime). "2026-12-13T10:00:00" with
no "Z" or offset is a 422: whose 10:00? A ledger can't guess.
"""

import datetime as dt
import uuid
from decimal import Decimal
from typing import Literal

from pydantic import AwareDatetime, Field, model_validator

from app.models.portfolio import MAX_NOTE_LENGTH
from app.schemas.account import CoinIdText, CurrencyCode, StrictRequest
from app.schemas.common import CamelModel, DecimalText, DecimalTextIn, SignedDecimalText, UtcDateTime

TransactionType = Literal["BUY", "SELL", "TRANSFER_IN"]

# One import holds at most this many holdings (an old phone's whole list).
MAX_HOLDINGS_IMPORT = 1_000
DEFAULT_PAGE_SIZE = 50
MAX_PAGE_SIZE = 200


def require_positive_amount(amount: Decimal | None) -> None:
    if amount is not None and amount <= 0:
        raise ValueError("amount must be more than 0")


# ------------------------------------------------------------------ the ledger


class TransactionCreate(StrictRequest):
    id: uuid.UUID = Field(description="Made on the phone when the person taps Save; a retry sends the same id.")
    coin_id: CoinIdText
    type: TransactionType
    amount: DecimalTextIn = Field(description="Coins, more than 0 (the type says which way).", examples=["0.5"])
    price: DecimalTextIn = Field(description="Per coin, in `currency`. 0 is allowed (an airdrop).", examples=["40000"])
    fee: DecimalTextIn = Field(default=Decimal(0), description="In `currency`.", examples=["12.5"])
    currency: CurrencyCode
    executed_at: AwareDatetime = Field(description="When it happened, with a zone (ISO-8601).")
    note: str | None = Field(default=None, max_length=MAX_NOTE_LENGTH)

    @model_validator(mode="after")
    def amount_is_positive(self):
        require_positive_amount(self.amount)
        return self


class TransactionUpdate(StrictRequest):
    """
    Send only what changed. The type and the coin can't change (delete and
    create instead). `note: null` clears the note; null for any other field
    is a 422.
    """

    amount: DecimalTextIn = Field(default=None)
    price: DecimalTextIn = Field(default=None)
    fee: DecimalTextIn = Field(default=None)
    currency: CurrencyCode = Field(default=None)
    executed_at: AwareDatetime = Field(default=None)
    note: str | None = Field(default=None, max_length=MAX_NOTE_LENGTH)

    @model_validator(mode="after")
    def amount_is_positive(self):
        require_positive_amount(self.amount)
        return self


class TransactionResponse(CamelModel):
    id: uuid.UUID
    coin_id: str
    type: TransactionType
    amount: DecimalText
    price: DecimalText
    fee: DecimalText
    currency: CurrencyCode
    usd_rate: DecimalText = Field(description="1 USD = usdRate × currency, on rateDate (1 for USD).")
    rate_date: dt.date
    executed_at: UtcDateTime
    note: str | None
    created_at: UtcDateTime
    updated_at: UtcDateTime


class TransactionPageResponse(CamelModel):
    items: list[TransactionResponse]
    next_cursor: str | None = Field(description="Pass as `cursor` for the next page; null = this was the last one.")


# ------------------------------------------------------------------ import


class HoldingImportItem(StrictRequest):
    id: uuid.UUID = Field(description="The phone's own id for the holding (iOS: its UUID; Android: one made once and kept).")
    coin_id: CoinIdText
    amount: DecimalTextIn
    buy_price: DecimalTextIn
    currency: CurrencyCode = Field(
        default="USD",
        description="Holdings saved before the server existed are in USD: the apps showed dollar prices "
        "with the chosen currency's symbol, never converted.",
    )
    added_at: AwareDatetime | None = None

    @model_validator(mode="after")
    def amount_is_positive(self):
        require_positive_amount(self.amount)
        return self


class PortfolioImportRequest(StrictRequest):
    items: list[HoldingImportItem] = Field(max_length=MAX_HOLDINGS_IMPORT)


class SkippedHoldingResponse(CamelModel):
    id: str
    reason: Literal["UNKNOWN_COIN", "ID_TAKEN", "PORTFOLIO_FULL", "FX_RATE_UNAVAILABLE", "TOO_OLD"]


class PortfolioImportResponse(CamelModel):
    imported: int = Field(description="New BUY transactions.")
    already_there: int = Field(description="Already in your ledger (from an earlier import): left as they are.")
    skipped: list[SkippedHoldingResponse]


# ------------------------------------------------------------------ positions


class PositionResponse(CamelModel):
    coin_id: str
    amount: DecimalText = Field(description="Coins held now; \"0\" for a closed position (all sold).")
    average_cost: DecimalText | None = Field(description="Cost basis per coin; null when nothing is held.")
    cost_basis: DecimalText = Field(description="What the coins still held cost (FIFO, fees included).")
    realized_pnl: SignedDecimalText = Field(description="Profit or loss already made by selling.")
    price: DecimalText | None = Field(description="Today's price in the report currency; null when we have none.")
    price_stale: bool | None
    value: DecimalText | None
    unrealized_pnl: SignedDecimalText | None
    # Percentages are NUMBERS, as the market's change24hPct: they're for
    # display (2 decimals), never added up into money.
    unrealized_pnl_pct: float | None = Field(description="null when the cost basis is 0 (an airdrop).")
    allocation_pct: float | None = Field(description="Share of the portfolio's value.")
    change_24h_pct: float | None
    transactions: int


class PortfolioResponse(CamelModel):
    currency: CurrencyCode
    rate: DecimalText = Field(description="1 USD = rate × currency, today (what current values use).")
    rate_date: dt.date | None = Field(description="The ECB day of that rate; null for USD.")
    value: DecimalText = Field(description="Of every position with a price.")
    cost_basis: DecimalText
    unrealized_pnl: SignedDecimalText
    unrealized_pnl_pct: float | None
    realized_pnl: SignedDecimalText
    total_pnl: SignedDecimalText = Field(description="realized + unrealized.")
    change_24h: SignedDecimalText | None
    change_24h_pct: float | None
    complete: bool = Field(description="false when an open position has no price: the totals leave it out.")
    positions: list[PositionResponse]
    as_of: UtcDateTime


class HistoryPointResponse(CamelModel):
    time: str = Field(description="The moment the value is measured: the END of a bucket.")
    value: str


class PortfolioHistoryResponse(CamelModel):
    currency: CurrencyCode
    range: str
    resolution: str
    from_: str = Field(alias="from")
    to: str
    next_update_at: str
    points: list[HistoryPointResponse]
    missing_prices: list[str] = Field(description="Coins you held that had no price at some point: they add nothing there.")
