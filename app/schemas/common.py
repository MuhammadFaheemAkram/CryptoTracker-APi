"""
Building blocks shared by all schemas (carried over from FlagKit, with two
changes: our own camelCase rule, and the money types).

DATES ON THE WIRE
-----------------
Every instant leaves the API as ISO-8601 in UTC: "2026-12-13T09:30:00.123Z".
PostgreSQL returns TIMESTAMPTZ values as aware datetimes in UTC (the engine
sets the session time zone, app/core/database.py), and `UtcDateTime` below
writes them with a "Z". The phone parses that into an Instant / Date and
formats it in ITS OWN time zone. The server never sends "2h ago".

MONEY ON THE WIRE
-----------------
`DecimalText` (responses) and `DecimalTextIn` (requests): see
app/domain/money.py for why money travels as text.
"""

from datetime import UTC, datetime
from decimal import Decimal
from typing import Annotated

from pydantic import BaseModel, BeforeValidator, ConfigDict, PlainSerializer, WithJsonSchema

from app.domain.money import DECIMAL_TEXT_PATTERN, SIGNED_DECIMAL_TEXT_PATTERN, decimal_to_text, parse_decimal_text


def camel_case(name: str) -> str:
    """
    change_24h_pct -> change24hPct, volume_24h -> volume24h, sparkline_7d -> sparkline7d.

    WHY NOT PYDANTIC'S to_camel? It capitalises the first character after
    EVERY digit run too: change_24h_pct -> "change24HPct", sparkline_7d ->
    "sparkline7D". A Kotlin or Swift developer writes `change24hPct`, the
    names don't match, and the field silently decodes as missing. (The iOS
    app's CoinDTO documents the same trap in Swift's .convertFromSnakeCase.)
    Rule here: upper-case the first letter of each later part ONLY, and leave
    a part that starts with a digit exactly as it is.
    """
    parts = name.split("_")
    result = parts[0]
    for part in parts[1:]:
        if part == "":
            continue
        result = result + part[0].upper() + part[1:]
    return result


class CamelModel(BaseModel):
    """
    snake_case in Python (`market_cap`), camelCase in JSON (`marketCap`), the
    keys the Android and iOS DTOs use. Converted automatically both ways.
      from_attributes=True  -> can be built straight from a SQLAlchemy object
      populate_by_name=True -> snake_case input also accepted (handy in tests)
    """

    model_config = ConfigDict(
        alias_generator=camel_case,
        populate_by_name=True,
        from_attributes=True,
    )


def utc_z_text(value: datetime) -> str:
    """2026-12-13 09:30:00.123+00:00 -> "2026-12-13T09:30:00.123Z" (milliseconds, UTC, "Z")."""
    if value.tzinfo is None:
        raise ValueError("Naive datetime reached the API: every instant must be timezone-aware")
    utc = value.astimezone(UTC)
    return utc.strftime("%Y-%m-%dT%H:%M:%S.") + f"{utc.microsecond // 1000:03d}Z"


UtcDateTime = Annotated[datetime, PlainSerializer(utc_z_text, return_type=str)]


# ------------------------------------------------------------------ money

# OUT: a Decimal in Python, the shortest exact text in JSON ("67240.5").
# WithJsonSchema: /openapi.json says "string with this pattern", which is what
# the client actually receives (without it, it would document a number).
DecimalText = Annotated[
    Decimal,
    PlainSerializer(decimal_to_text, return_type=str),
    WithJsonSchema({"type": "string", "pattern": DECIMAL_TEXT_PATTERN, "examples": ["67240.5"]}),
]

# OUT, may be negative (from Phase 6: a profit or loss).
SignedDecimalText = Annotated[
    Decimal,
    PlainSerializer(decimal_to_text, return_type=str),
    WithJsonSchema({"type": "string", "pattern": SIGNED_DECIMAL_TEXT_PATTERN, "examples": ["-12.5"]}),
]

# IN: only text in our format becomes a Decimal (a JSON number is a 422 with
# a clear message). Not used by any Phase 1 route: Phase 6's transactions are
# the first money a phone SENDS. Written and tested now, so there is one rule
# from the start (tests/test_money.py).
DecimalTextIn = Annotated[
    Decimal,
    BeforeValidator(parse_decimal_text),
    PlainSerializer(decimal_to_text, return_type=str),
    WithJsonSchema({"type": "string", "pattern": DECIMAL_TEXT_PATTERN, "examples": ["0.25"]}),
]


def sent_fields(model: BaseModel) -> dict:
    """
    A PATCH body's fields that the phone SENT, as Python values (Decimal,
    datetime...). Not model_dump(exclude_unset=True): that runs the
    serializers, so money arrives as TEXT ("105"), which never equals the
    stored Decimal (found in Phase 7A: every unchanged PATCH bumped the
    alert's version; Phase 6B's transactions only worked because asyncpg
    accepts text for a numeric column).
    """
    fields = {}
    for name in model.model_fields_set:
        fields[name] = getattr(model, name)
    return fields
