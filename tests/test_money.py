"""
Money on the wire (app/domain/money.py) and the camelCase rule
(app/schemas/common.py): the two conventions every later phase relies on.

Hypothesis generates thousands of decimals, including the 38-digit ones that
NUMERIC(38, 18) can hold and Python's default 28-digit context can't.
"""

from decimal import Decimal

import pytest
from hypothesis import given
from hypothesis import strategies as st
from pydantic import BaseModel, ValidationError

from app.domain.money import (
    DECIMAL_TEXT,
    MAX_FRACTION_DIGITS,
    MAX_INTEGER_DIGITS,
    MoneyFormatError,
    decimal_to_text,
    parse_decimal_text,
)
from app.schemas.common import DecimalText, DecimalTextIn, camel_case

# ------------------------------------------------------------ decimal_to_text


@pytest.mark.parametrize(
    "value, text",
    [
        (Decimal("67240.500000000000000000"), "67240.5"),  # what NUMERIC(38, 18) gives back
        (Decimal("1324500000000.000000000000000000"), "1324500000000"),  # never "1.3245E+12"
        (Decimal("0.000024100000000000"), "0.0000241"),  # never "2.41E-5"
        (Decimal("0E-18"), "0"),
        (Decimal("-0"), "0"),
        (Decimal("-12.50"), "-12.5"),
        (Decimal("100"), "100"),  # normalize() alone would say "1E+2"
    ],
)
def test_decimal_to_text_is_the_shortest_exact_form(value, text):
    assert decimal_to_text(value) == text


def test_the_28_digit_trap():
    """
    Python's default context rounds every operation to 28 significant digits.
    A full NUMERIC(38, 18) value must come back with all 38.
    """
    full = Decimal("12345678901234567890.123456789012345678")
    assert format(full.normalize(), "f") == "12345678901234567890.12345679"  # the trap itself
    assert decimal_to_text(full) == "12345678901234567890.123456789012345678"


def test_nan_and_infinity_never_reach_a_response():
    with pytest.raises(ValueError):
        decimal_to_text(Decimal("NaN"))
    with pytest.raises(ValueError):
        decimal_to_text(Decimal("Infinity"))


# --------------------------------------------------------- parse_decimal_text


@pytest.mark.parametrize("text", ["0", "1", "67240.5", "0.0000241", "0.50", "12345678901234567890.123456789012345678"])
def test_plain_decimal_text_is_accepted(text):
    assert parse_decimal_text(text) == Decimal(text)


@pytest.mark.parametrize(
    "bad",
    [
        "", " 1", "1 ", "+1", "-1", "1.", ".5", "01", "1e5", "1E-3", "NaN", "Infinity", "0x10", "1,5", "١٢",
        "123456789012345678901",  # 21 digits before the point
        "1.1234567890123456789",  # 19 after it
    ],
)
def test_anything_else_is_refused(bad):
    with pytest.raises(MoneyFormatError):
        parse_decimal_text(bad)


@pytest.mark.parametrize("not_text", [0.1, 1, True, None, ["1"], {"amount": "1"}])
def test_json_numbers_and_other_types_are_refused(not_text):
    with pytest.raises(MoneyFormatError):
        parse_decimal_text(not_text)


def test_negative_amounts_only_when_allowed():
    assert parse_decimal_text("-12.5", allow_negative=True) == Decimal("-12.5")
    with pytest.raises(MoneyFormatError):
        parse_decimal_text("-12.5")
    with pytest.raises(MoneyFormatError):
        parse_decimal_text("--1", allow_negative=True)


# -------------------------------------------------------------- properties

# Any amount NUMERIC(38, 18) can hold: up to 20 digits before the point, 18 after.
integer_parts = st.integers(min_value=0, max_value=10**MAX_INTEGER_DIGITS - 1)
fraction_parts = st.integers(min_value=0, max_value=10**MAX_FRACTION_DIGITS - 1)


@st.composite
def storable_amounts(draw) -> Decimal:
    whole = draw(integer_parts)
    fraction = draw(fraction_parts)
    return Decimal(f"{whole}.{fraction:018d}")


@given(storable_amounts())
def test_any_storable_amount_survives_the_round_trip(amount):
    text = decimal_to_text(amount)
    assert DECIMAL_TEXT.fullmatch(text), text  # the server only ever sends what it would accept
    assert parse_decimal_text(text) == amount  # exactly, not "close"


@given(storable_amounts())
def test_one_amount_has_one_spelling(amount):
    """However the database padded it, the same amount gives the same text (and so the same ETag)."""
    padded = Decimal(f"{amount:.18f}")
    assert decimal_to_text(padded) == decimal_to_text(amount)


# ------------------------------------------------------ the Pydantic types


class Holding(BaseModel):
    amount: DecimalTextIn


class Price(BaseModel):
    price: DecimalText


def test_decimal_text_in_turns_text_into_a_decimal_and_back():
    holding = Holding.model_validate({"amount": "0.10"})
    assert holding.amount == Decimal("0.1")
    assert holding.model_dump(mode="json") == {"amount": "0.1"}


def test_decimal_text_in_explains_a_json_number():
    with pytest.raises(ValidationError) as caught:
        Holding.model_validate({"amount": 0.1})
    assert "JSON numbers lose precision" in str(caught.value)


def test_ten_times_point_one_is_exactly_one():
    """The whole point: the sum a portfolio will do in Phase 6."""
    total = Decimal("0")
    for _ in range(10):
        total = total + Holding.model_validate({"amount": "0.1"}).amount
    assert total == Decimal("1")
    float_total = 0.0
    for _ in range(10):
        float_total = float_total + 0.1
    assert float_total != 1.0  # 0.9999999999999999


def test_decimal_text_is_documented_as_a_string():
    schema = Price.model_json_schema()["properties"]["price"]
    assert schema["type"] == "string"
    assert schema["pattern"].startswith("^")


# --------------------------------------------------------------- camelCase


@pytest.mark.parametrize(
    "name, camel",
    [
        ("change_24h_pct", "change24hPct"),  # pydantic's to_camel says "change24HPct"
        ("volume_24h", "volume24h"),
        ("sparkline_7d", "sparkline7d"),
        ("market_cap", "marketCap"),
        ("all_time_high", "allTimeHigh"),
        ("id", "id"),
    ],
)
def test_camel_case_matches_what_kotlin_and_swift_developers_write(name, camel):
    assert camel_case(name) == camel
