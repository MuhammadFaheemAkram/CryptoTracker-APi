"""
Exports test vectors for the apps' copy of the portfolio arithmetic (Android 7A).

WHY
---
The phone values a portfolio on its own: offline, signed out, and between
two server answers on every price tick. So the FIFO in app/domain/ledger.py
exists twice, in Python and in Kotlin, and the two must agree to the last
digit, or the portfolio screen shows one profit and the server another.

Rather than trusting that a port "looks the same", this script runs the REAL
Python code over a few hundred ledgers (hand-written ones for the rules that
matter, plus random ones) and writes what it computed into a JSON file the
app's tests replay:

    transactions in  ->  positions out (amount, cost basis, realized, average)
                     or  "oversold" (which sale, how much was held)

The same idea as FlagKit's evaluation vectors and RoamReady's fractional
index vectors: the server is the reference, the apps prove they match it.

CURRENCIES are part of each case: every transaction has its currency and
`usd_rate`, and the case says which currency to report in and the report
currency's rate on each transaction's day. So the vectors also check how the
phone turns those into `Entry.factor` (portfolio_service.ledger_in's rule):

    same currency      factor 1
    report in USD      1 / usd_rate
    otherwise          report_rate_on_that_day / usd_rate

Run (from the project folder):

    .venv/bin/python -m scripts.export_ledger_vectors ~/AndroidStudioProjects/CryptoTracker/app/src/test/resources/ledger_vectors.json

Deterministic: a fixed random seed, so a re-run only changes the file when
the arithmetic changed.
"""

import json
import random
import sys
from datetime import UTC, datetime, timedelta
from decimal import Decimal, localcontext
from pathlib import Path

from app.domain.ledger import BUY, SELL, TRANSFER_IN, Entry, Oversold, money, replay
from app.domain.money import MONEY_CONTEXT, decimal_to_text

SEED = 20261216
RANDOM_CASES = 300
START = datetime(2025, 1, 1, 9, 0, tzinfo=UTC)

# 1 USD = rate x currency, roughly real, with a little noise per day.
BASE_RATES = {"USD": Decimal("1"), "EUR": Decimal("0.92421"), "GBP": Decimal("0.77177"), "JPY": Decimal("161.2")}


def factor_for(currency: str, usd_rate: Decimal, report_currency: str, report_rate: Decimal | None) -> Decimal:
    """portfolio_service.ledger_in's rule, written out once here for the vectors."""
    with localcontext(MONEY_CONTEXT):
        if currency == report_currency:
            return Decimal(1)
        if report_currency == "USD":
            return 1 / usd_rate
        return report_rate / usd_rate


def iso(moment: datetime) -> str:
    return moment.isoformat().replace("+00:00", "Z")


def run_case(name: str, report_currency: str, rows: list[dict]) -> dict:
    """rows: the transactions with currency, usdRate and reportRate. Returns the vector."""
    entries = []
    for row in rows:
        report_rate = None
        if row["reportRate"] is not None:
            report_rate = Decimal(row["reportRate"])
        factor = factor_for(row["currency"], Decimal(row["usdRate"]), report_currency, report_rate)
        entries.append(Entry(
            row["id"], row["coinId"], row["type"], Decimal(row["amount"]), Decimal(row["price"]),
            Decimal(row["fee"]), datetime.fromisoformat(row["executedAt"]), factor,
        ))
    case = {"name": name, "reportCurrency": report_currency, "transactions": rows}
    try:
        positions = replay(entries)
    except Oversold as error:
        case["oversold"] = {
            "coinId": error.coin_id,
            "transactionId": error.entry_id,
            "held": decimal_to_text(error.held),
            "selling": decimal_to_text(error.selling),
        }
        return case
    expected = {}
    for coin_id, position in sorted(positions.items()):
        average = position.average_cost
        expected[coin_id] = {
            "amount": decimal_to_text(position.amount),
            # money(): rounded to the 18 places the wire carries, as the API sends them.
            "costBasis": decimal_to_text(money(position.cost_basis)),
            "realizedPnl": decimal_to_text(money(position.realized)),
            "averageCost": None if average is None else decimal_to_text(money(average)),
            "transactions": position.transactions,
        }
    case["positions"] = expected
    return case


def row(id_: str, coin: str, type_: str, amount: str, price: str, fee: str, at: datetime,
        currency: str = "USD", usd_rate: str = "1", report_rate: str | None = None) -> dict:
    return {
        "id": id_, "coinId": coin, "type": type_, "amount": amount, "price": price, "fee": fee,
        "executedAt": iso(at), "currency": currency, "usdRate": usd_rate, "reportRate": report_rate,
    }


def hand_cases() -> list[dict]:
    """The rules ledger.py's docstring promises, one case each."""
    t = START
    hour = timedelta(hours=1)
    return [
        run_case("the docstring example: sell 1.5 of two lots", "USD", [
            row("a1", "bitcoin", BUY, "1", "30000", "0", t),
            row("a2", "bitcoin", BUY, "1", "40000", "0", t + hour),
            row("a3", "bitcoin", SELL, "1.5", "50000", "0", t + 2 * hour),
        ]),
        run_case("fees: a buy's fee is cost, a sale's fee lowers proceeds", "USD", [
            row("b1", "ethereum", BUY, "2", "3000", "10", t),
            row("b2", "ethereum", SELL, "1", "3500", "5", t + hour),
        ]),
        run_case("a full exit leaves no dust", "USD", [
            row("c1", "solana", BUY, "3", "33.333333333333333333", "0.01", t),
            row("c2", "solana", SELL, "1", "40", "0", t + hour),
            row("c3", "solana", SELL, "2", "45", "0", t + 2 * hour),
        ]),
        run_case("same instant: the buy counts before the sale", "USD", [
            row("z9", "cardano", SELL, "5", "0.5", "0", t),
            row("a0", "cardano", BUY, "5", "0.4", "0", t),
        ]),
        run_case("same instant, same type: ordered by id", "USD", [
            row("d2", "bitcoin", BUY, "1", "200", "0", t),
            row("d1", "bitcoin", BUY, "1", "100", "0", t),
            row("d3", "bitcoin", SELL, "1", "300", "0", t + hour),
        ]),
        run_case("an airdrop: a transfer in at price 0", "USD", [
            row("e1", "dogecoin", TRANSFER_IN, "1000", "0", "0", t),
        ]),
        run_case("oversold at the end", "USD", [
            row("f1", "bitcoin", BUY, "1", "100", "0", t),
            row("f2", "bitcoin", SELL, "1.5", "100", "0", t + hour),
        ]),
        run_case("oversold in the middle: a sale back-dated before its buy", "USD", [
            row("g1", "bitcoin", SELL, "1", "100", "0", t),
            row("g2", "bitcoin", BUY, "1", "90", "0", t + hour),
        ]),
        run_case("a euro buy shown in euros costs what was typed", "EUR", [
            row("h1", "bitcoin", BUY, "0.5", "40000", "15", t, "EUR", "0.91"),
        ]),
        run_case("a euro buy shown in dollars: divided by its day's rate", "USD", [
            row("i1", "bitcoin", BUY, "0.5", "40000", "15", t, "EUR", "0.91"),
            row("i2", "bitcoin", SELL, "0.2", "45000", "0", t + hour, "EUR", "0.92"),
        ]),
        run_case("a dollar buy shown in pounds: that day's pound rate", "GBP", [
            row("j1", "ethereum", BUY, "2", "3100", "0", t, "USD", "1", "0.79"),
            row("j2", "ethereum", BUY, "1", "450000", "0", t + hour, "JPY", "150.5", "0.78"),
        ]),
        run_case("38 digits: the 28-digit trap", "USD", [
            row("k1", "bitcoin", BUY, "12345678901234567890.123456789012345678", "0.000000000000000001", "0", t),
            row("k2", "bitcoin", SELL, "0.000000000000000001", "1", "0", t + hour),
        ]),
    ]


def random_amount(rng: random.Random) -> Decimal:
    digits = rng.choice([0, 2, 4, 8, 18])
    whole = rng.choice([0, 0, 1, 3, 12, 250, 10_000])
    fraction = rng.randrange(1, 10 ** digits) if digits else 0
    value = Decimal(whole) + (Decimal(fraction).scaleb(-digits) if digits else 0)
    if value == 0:
        value = Decimal("0.5")
    return value


def random_price(rng: random.Random) -> Decimal:
    return Decimal(rng.randrange(0, 10_000_000)).scaleb(-rng.choice([0, 2, 6]))


def random_case(rng: random.Random, number: int) -> dict:
    coins = rng.sample(["bitcoin", "ethereum", "solana", "dogecoin"], rng.randint(1, 3))
    report_currency = rng.choice(["USD", "USD", "EUR", "GBP", "JPY"])
    held = {coin: Decimal(0) for coin in coins}
    rows = []
    moment = START + timedelta(days=rng.randrange(0, 300))
    for index in range(rng.randint(1, 12)):
        coin = rng.choice(coins)
        # Mostly forward in time; sometimes the same instant, sometimes back-dated.
        step = rng.choices(
            [timedelta(0), timedelta(minutes=5), timedelta(days=1), timedelta(days=-2)], weights=[2, 3, 6, 1],
        )[0]
        moment = moment + step
        currency = rng.choice(["USD", "USD", "EUR", "GBP", "JPY"])
        usd_rate = BASE_RATES[currency] * (1 + Decimal(rng.randrange(-300, 300)) / 10_000)
        report_rate = None
        if report_currency not in ("USD", currency):
            report_rate = BASE_RATES[report_currency] * (1 + Decimal(rng.randrange(-300, 300)) / 10_000)
        with localcontext(MONEY_CONTEXT):
            if held[coin] > 0 and rng.random() < 0.4:
                type_ = SELL
                if rng.random() < 0.1:
                    amount = held[coin] + Decimal("0.00000001")  # an oversell, now and then
                elif rng.random() < 0.3:
                    amount = held[coin]  # a full exit
                else:
                    amount = (held[coin] * Decimal(rng.randrange(1, 100)) / 100).quantize(Decimal(1).scaleb(-18))
                    if amount == 0:
                        amount = held[coin]
                held[coin] = held[coin] - amount
            else:
                type_ = rng.choice([BUY, BUY, BUY, TRANSFER_IN])
                amount = random_amount(rng)
                held[coin] = held[coin] + amount
        price = random_price(rng) if type_ != TRANSFER_IN or rng.random() < 0.5 else Decimal(0)
        fee = Decimal(rng.choice([0, 0, 1, 250])).scaleb(-2)
        rows.append(row(
            f"r{number:03d}-{index:02d}", coin, type_, decimal_to_text(amount), decimal_to_text(price),
            decimal_to_text(fee), moment, currency, decimal_to_text(usd_rate),
            None if report_rate is None else decimal_to_text(report_rate),
        ))
    return run_case(f"random {number}", report_currency, rows)


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit("usage: python -m scripts.export_ledger_vectors <output.json>")
    rng = random.Random(SEED)
    cases = hand_cases() + [random_case(rng, number) for number in range(RANDOM_CASES)]
    document = {
        "about": "Made by cryptotracker-api scripts/export_ledger_vectors.py from app/domain/ledger.py. "
                 "Do not edit by hand: re-run the script.",
        "precision": 80,
        "rounding": "HALF_EVEN",
        "cases": cases,
    }
    output = Path(sys.argv[1]).expanduser()
    output.parent.mkdir(parents=True, exist_ok=True)
    # One case per line: small, and a re-run's diff shows which cases changed.
    lines = [json.dumps(case, separators=(",", ":")) for case in cases]
    header = json.dumps({key: value for key, value in document.items() if key != "cases"})[:-1]
    output.write_text(header + ', "cases": [\n' + ",\n".join(lines) + "\n]}\n")
    oversold = sum(1 for case in cases if "oversold" in case)
    print(f"{len(cases)} cases ({oversold} oversold) -> {output}")


if __name__ == "__main__":
    main()
