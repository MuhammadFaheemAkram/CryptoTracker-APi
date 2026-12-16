"""
What a fired alert SAYS (Phase 7A): the notification's title, body and data.

    title   "Bitcoin above €65,000"
    body    "BTC is at €65,120.40 (+3.12% in 24 h)."
    data    {"alertId", "alertKind", "coinId", "value", "target", "currency", "change24hPct"}

WHY THE SERVER WRITES TEXT AT ALL
A push notification (Phase 7B) is shown by the phone's operating system
while the app is closed: the app gets no chance to format it. So the text
is made here, once, and stored with the notification. `data` carries the
same facts as plain values, so the apps' in-app list can show them their
own way (their locale, their number format) and open the right coin.

THE NUMBER FORMAT: deliberately simple. Grouped thousands; 2 decimals from
1 up (0 for yen); 4 significant digits below 1 (a $0.00001234 coin must not
read "$0.00"). A whole-number target shows without ".00": "€65,000".
"""

from decimal import ROUND_HALF_EVEN, Decimal

from app.domain.alert_book import Firing
from app.domain.ledger import money
from app.domain.money import decimal_to_text, round_significant
from app.models.alert import CHANGE_DOWN, CHANGE_UP, PRICE_ABOVE, PRICE_BELOW

SYMBOLS = {"USD": "$", "EUR": "€", "GBP": "£", "JPY": "¥"}
# A change alert has no currency: its body shows the dollar price.
CHANGE_ALERT_CURRENCY = "USD"


def format_money(value: Decimal, currency: str, trim_whole: bool = False) -> str:
    symbol = SYMBOLS.get(currency, currency + " ")
    if currency == "JPY":
        return f"{symbol}{value.quantize(Decimal(1), rounding=ROUND_HALF_EVEN):,}"
    if value >= 1:
        rounded = value.quantize(Decimal("0.01"), rounding=ROUND_HALF_EVEN)
        if trim_whole and rounded == rounded.to_integral_value():
            return f"{symbol}{rounded.to_integral_value():,}"
        return f"{symbol}{rounded:,}"
    if value == 0:
        return f"{symbol}0"
    return f"{symbol}{decimal_to_text(round_significant(value, 4))}"


def format_percent(value: Decimal | float) -> str:
    """A 24 h change with its sign: "+3.12%", "-8%"."""
    rounded = Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_EVEN)
    text = f"{abs(rounded)}"
    if text.endswith(".00"):
        text = text[:-3]
    if rounded < 0:
        return f"-{text}%"
    return f"+{text}%"


def alert_message(firing: Firing, price_usd: Decimal, change_pct: float) -> tuple[str, str, dict]:
    """(title, body, data) for one firing."""
    alert = firing.alert
    name = alert.coin_name or alert.coin_id
    symbol = alert.coin_symbol or alert.coin_id
    change_text = format_percent(change_pct)

    if alert.kind in (PRICE_ABOVE, PRICE_BELOW):
        currency = alert.currency or "USD"
        word = "above" if alert.kind == PRICE_ABOVE else "below"
        title = f"{name} {word} {format_money(alert.target, currency, trim_whole=True)}"
        body = f"{symbol} is at {format_money(firing.value, currency)} ({change_text} in 24 h)."
        value_text = decimal_to_text(money(firing.value))
        target_text = decimal_to_text(alert.target)
    else:
        currency = CHANGE_ALERT_CURRENCY
        word = "up" if alert.kind == CHANGE_UP else "down"
        title = f"{name} {word} {decimal_to_text(alert.target)}% in 24 h"  # as typed: "7.5%"
        body = f"{symbol} is at {format_money(price_usd, currency)} ({change_text} in 24 h)."
        value_text = None
        target_text = None

    data = {
        "alertId": str(alert.id),
        "alertKind": alert.kind,
        "coinId": alert.coin_id,
        "currency": currency,
        # Money as text, percentages as numbers (the API's rule).
        "target": target_text,
        "targetPct": float(alert.target) if alert.kind in (CHANGE_UP, CHANGE_DOWN) else None,
        "value": value_text,
        "change24hPct": round(change_pct, 2),
        "priceUsd": decimal_to_text(price_usd),
    }
    return title, body, data
