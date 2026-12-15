"""
MONEY ON THE WIRE: exact decimals as text.

THE PROBLEM WITH JSON NUMBERS
-----------------------------
JSON has one number type, and almost every parser reads it as an IEEE-754
double (Kotlin's Double, Swift's Double, JavaScript's number). A double
can't hold 0.1 exactly:

    0.1 + 0.2            -> 0.30000000000000004
    float("67240.50")    -> fine to look at, but not the number you typed

For a price on a screen that's invisible. For a portfolio it isn't: 0.1 BTC
bought ten times must be exactly 1 BTC, or "sell everything" leaves dust
behind, and a profit figure is off by a fraction of a cent that never goes
away. So, as Coinbase and Kraken do, money travels as TEXT:

    "price": "67240.5"          (not 67240.5)

and each side parses it into an exact decimal type:
    Python  decimal.Decimal      Kotlin  java.math.BigDecimal      Swift  Decimal
(The iOS app already does this; Android's mapper will in 7A.)

THE RULES, IN ONE PLACE
-----------------------
  - In the database: NUMERIC(38, 18): 20 digits before the point, 18 after.
    18 because that is how finely Ethereum-style tokens are divided (1 ETH =
    10^18 wei); 20 because nothing we count comes near 10^20 (Bitcoin's
    market cap is ~10^12 dollars).
  - Out of the API: decimal_to_text(). The SHORTEST exact form: no trailing
    zeros ("67240.50" -> "67240.5"), never an exponent ("1.3245E+12" ->
    "1324500000000"). Formatting for people ($67,240.50, two decimals, the
    user's locale) is the PHONE's job.
  - Into the API: parse_decimal_text(). Text only, plain digits only: a JSON
    number is refused (its precision was already lost before we saw it), and
    so are NaN, Infinity, exponents, "+1", " 1", "1." and ".5".
  - Percentages (change24hPct) and chart points are plain JSON numbers:
    they are for drawing, never added up or stored back (see
    docs/API_CONTRACT.md).

Android analogy: the reason you use BigDecimal, not Double, for anything a
bank would care about.
"""

import re
from decimal import Context, Decimal

MAX_INTEGER_DIGITS = 20
MAX_FRACTION_DIGITS = 18

# THE 28-DIGIT TRAP. Python's Decimal is exact when you CREATE one, but every
# OPERATION (normalize, +, *, quantize) rounds to the current context's
# precision, which is 28 significant digits by default. NUMERIC(38, 18) holds
# 38: "12345678901234567890.123456789012345678".normalize() would quietly
# come back rounded. So money operations name their context explicitly, with
# room to spare (a product of two 38-digit numbers has up to 76 digits).
MONEY_CONTEXT = Context(prec=80)

# Plain digits, an optional fraction, nothing else. "0", "12.5", "0.000024".
# No leading zeros ("007"), so one number has one spelling on the way in too.
DECIMAL_TEXT = re.compile(r"(0|[1-9][0-9]{0,19})(\.[0-9]{1,18})?")
SIGNED_DECIMAL_TEXT = re.compile(r"-?(0|[1-9][0-9]{0,19})(\.[0-9]{1,18})?")

# For /openapi.json: what a client generator should expect.
DECIMAL_TEXT_PATTERN = r"^(0|[1-9][0-9]{0,19})(\.[0-9]{1,18})?$"
SIGNED_DECIMAL_TEXT_PATTERN = r"^-?(0|[1-9][0-9]{0,19})(\.[0-9]{1,18})?$"


class MoneyFormatError(ValueError):
    """The text isn't an amount in our wire format. The message says why, for the 422."""


def parse_decimal_text(value: object, allow_negative: bool = False) -> Decimal:
    """
    "0.5" -> Decimal("0.5"). Anything else -> MoneyFormatError.

    `value` is typed `object` on purpose: this is the door where untrusted
    JSON comes in, and the most common mistake (a JSON number) must get a
    clear message, not a crash.
    """
    if isinstance(value, bool) or isinstance(value, (int, float)):
        raise MoneyFormatError('an amount as text, e.g. "0.5": JSON numbers lose precision')
    if not isinstance(value, str):
        raise MoneyFormatError('an amount as text, e.g. "0.5"')

    if allow_negative:
        pattern = SIGNED_DECIMAL_TEXT
    else:
        pattern = DECIMAL_TEXT
    if pattern.fullmatch(value) is None:
        raise MoneyFormatError(
            f'plain digits with at most {MAX_INTEGER_DIGITS} before and {MAX_FRACTION_DIGITS} after the point, e.g. "67240.5"'
        )
    return Decimal(value)


def decimal_to_text(value: Decimal) -> str:
    """
    Decimal -> the shortest exact text. What every money field in a response
    goes through (app/schemas/common.py's DecimalText).

        Decimal("67240.500000000000000000")  -> "67240.5"     (NUMERIC(38,18) pads to 18 places)
        Decimal("1324500000000")             -> "1324500000000"
        Decimal("0.0000241")                 -> "0.0000241"
        Decimal("-0")                        -> "0"
    """
    if not value.is_finite():
        # NaN or Infinity reaching a response is a bug upstream: fail loudly
        # (a 500 we notice) rather than send text no client can parse.
        raise ValueError(f"Not a finite amount: {value}")
    if value == 0:
        return "0"  # also turns "-0" and "0E-18" into plain "0"
    # normalize() drops trailing zeros but may switch to exponent form
    # (Decimal("1.3245E+12")); format "f" writes it out as plain digits again.
    # MONEY_CONTEXT: see the 28-digit trap above.
    return format(value.normalize(MONEY_CONTEXT), "f")


# --- Amounts from upstream APIs (Phase 3) -----------------------------------

_SMALLEST_STEP = Decimal(1).scaleb(-MAX_FRACTION_DIGITS)  # 1e-18: the column's last digit
_LARGEST = Decimal(10) ** MAX_INTEGER_DIGITS


def round_significant(value: Decimal, digits: int) -> Decimal:
    """
    Keep `digits` significant digits (and never more than 18 decimal places).

        round_significant(Decimal("46683.95146672096"), 8)       -> 46683.951
        round_significant(Decimal("0.000003210821887336593"), 8) -> 0.0000032108219

    For prices that arrive as JSON FLOATS (CoinGecko): a float carries
    15-17 significant digits, and an average across exchanges isn't
    meaningful to the 17th. Rounding here means the digits we store and send
    are digits somebody measured.
    """
    if value == 0:
        return Decimal(0)
    step = Decimal(1).scaleb(value.adjusted() - (digits - 1))
    if step < _SMALLEST_STEP:
        step = _SMALLEST_STEP
    return value.quantize(step, context=MONEY_CONTEXT)


def upstream_amount(value: object) -> Decimal | None:
    """
    A number from an upstream's JSON (parsed with parse_float=Decimal, so
    never a float) -> an amount NUMERIC(38, 18) can hold, or None.

    None for: null, negative, NaN, or too big for the column. The caller keeps
    its last good value instead (app/services/catalogue_refresh.py).
    """
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, float):
        value = Decimal(repr(value))  # never expected: parse with parse_float=Decimal
    if isinstance(value, int):
        value = Decimal(value)
    if not isinstance(value, Decimal) or not value.is_finite() or value < 0 or value >= _LARGEST:
        return None
    if value.as_tuple().exponent < -MAX_FRACTION_DIGITS:
        value = value.quantize(_SMALLEST_STEP, context=MONEY_CONTEXT)
    return value
