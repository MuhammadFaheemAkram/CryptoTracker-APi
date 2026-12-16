"""
Phase 6A shapes: the watchlist, settings and FX rates.

REQUESTS use extra="forbid" (as the auth schemas): a misspelled field
("afterCoin") is a 422 naming it, never silently ignored, which for a move
would quietly send the coin to the top.
"""

import datetime as dt
from datetime import datetime
from typing import Annotated, Literal

from pydantic import ConfigDict, Field

from app.models.coin import COIN_ID_PATTERN
from app.schemas.common import CamelModel, DecimalText, IsoInstant, UtcDateTime

CoinIdText = Annotated[str, Field(min_length=1, max_length=64, pattern=COIN_ID_PATTERN, examples=["bitcoin"])]
CurrencyCode = Literal["USD", "EUR", "GBP", "JPY"]
AppearanceMode = Literal["SYSTEM", "LIGHT", "DARK"]

# One import holds at most this many stars (an old phone's whole list fits:
# the catalogue has 32 coins; the server's limit is settings.watchlist_max_items).
MAX_IMPORT_ITEMS = 500


class StrictRequest(CamelModel):
    model_config = ConfigDict(extra="forbid")


# ------------------------------------------------------------------ watchlist


class WatchlistItemResponse(CamelModel):
    coin_id: str
    added_at: UtcDateTime


class WatchlistResponse(CamelModel):
    """Your stars, IN YOUR ORDER: the array's order is the order (no index to sort by)."""

    items: list[WatchlistItemResponse]
    count: int


class StarRequest(StrictRequest):
    """Optional body of PUT /me/watchlist/{coinId}."""

    position: Literal["TOP", "BOTTOM"] = Field(
        default="BOTTOM",
        description="Where a NEW star goes: the end (default) or the top (for a newest-first list). "
        "Ignored when the coin is already starred: it keeps its place.",
    )


class MoveRequest(StrictRequest):
    after_coin_id: CoinIdText | None = Field(
        description="The coin it now follows, as the phone shows it after the drag; null = move to the top.",
    )


class ImportItemRequest(StrictRequest):
    coin_id: CoinIdText
    added_at: IsoInstant | None = Field(default=None, description="When the phone starred it, with a zone (kept; a future time becomes now).")


class WatchlistImportRequest(StrictRequest):
    items: list[ImportItemRequest] = Field(max_length=MAX_IMPORT_ITEMS, description="The phone's stars in ITS display order.")


class SkippedImportResponse(CamelModel):
    coin_id: str
    reason: Literal["UNKNOWN_COIN", "WATCHLIST_FULL"]


class WatchlistImportResponse(WatchlistResponse):
    imported: int = Field(description="Newly starred by this import.")
    already_there: int = Field(description="Were starred already: they kept their place.")
    skipped: list[SkippedImportResponse]


# ------------------------------------------------------------------ settings


class SettingsResponse(CamelModel):
    currency: CurrencyCode
    appearance: AppearanceMode
    updated_at: UtcDateTime | None = Field(description="Null until the first change (the defaults).")


class SettingsUpdate(StrictRequest):
    """Send only what changed. An explicit null is a 422 (a setting is never "nothing")."""

    # Literal types with a default of None: leaving a field out keeps it;
    # sending null fails validation, because null isn't one of the values.
    currency: CurrencyCode = Field(default=None)
    appearance: AppearanceMode = Field(default=None)


# ------------------------------------------------------------------ FX


class FxRatesResponse(CamelModel):
    base: Literal["USD"]
    # `dt.date`, not `date`: inside this class the FIELD named `date` would
    # shadow the type of the same name (Python evaluates the annotation in
    # the class body, where `date` is already the Field).
    date: dt.date | None = Field(description="The ECB business day these rates were published (a weekend gets Friday's). Null: none yet.")
    rates: dict[str, DecimalText] = Field(description='1 USD = rate × currency. Always contains "USD": "1".')
    stale: bool = Field(description="The newest rates are older than a normal weekend: the source can't be reached.")
    source: str
