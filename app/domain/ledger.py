"""
The portfolio's arithmetic (Phase 6B), pure: no database, no HTTP, no clock.
Transactions in, positions out. Tested on its own (tests/test_ledger.py,
with Hypothesis), the way app/market/candles.py is.

FIFO: FIRST IN, FIRST OUT
-------------------------
Every BUY or TRANSFER_IN opens a LOT: "0.5 BTC that cost 20,010 (fee
included)". A SELL takes coins from the OLDEST lots first:

    BUY  1 BTC at 30,000          lots: [1 @ 30,000]
    BUY  1 BTC at 40,000          lots: [1 @ 30,000, 1 @ 40,000]
    SELL 1.5 BTC at 50,000        takes the 30,000 lot and half the 40,000 one
                                  cost of what was sold = 30,000 + 20,000 = 50,000
                                  proceeds = 75,000 -> REALIZED profit 25,000
                                  left: [0.5 @ 20,000]: cost basis 20,000, average 40,000

FIFO is the default method in most tax systems (the US, the UK uses a
variant), and it's deterministic: the same ledger always gives the same
numbers on every phone.

    realized P/L    = what the sales brought in - what the sold coins cost
    cost basis      = what the coins STILL HELD cost (the open lots)
    unrealized P/L  = their value now - their cost basis
    average cost    = cost basis / amount held

FEES: a buy's fee is part of what the coins cost (it raises the lot's cost);
a sale's fee lowers what it brought in. Profit is after fees, as the money
in your account says.

REPLAY ORDER: by `executed_at`; at the same instant, coins coming in before
coins going out (a buy and a sale entered with the same minute must not
fail as an oversell), then by id, so the order is total and repeatable.

NEVER BELOW ZERO, AT ANY POINT IN TIME. Selling 2 BTC when you hold 1.5 is
refused, and so is any change that makes an EARLIER moment negative:
deleting last year's buy that a later sale relied on, or back-dating a
sale before the buy. The replay checks every step, not just the end
(`Oversold` says which sale and by how much).

CURRENCIES: every amount of money is converted into ONE report currency on
the way in (`Entry.factor`, from each transaction's own day's rate, see
app/services/portfolio_service.py), so the FIFO arithmetic never mixes
currencies.

PRECISION: Decimal with MONEY_CONTEXT (80 digits; Python's default 28 is the
trap app/domain/money.py describes). A partly sold lot keeps its cost
proportionally (cost × part / amount); a lot sold COMPLETELY gives up
exactly its remaining cost, so no dust is left behind after a full exit.
"""

from dataclasses import dataclass, field
from datetime import datetime
from decimal import ROUND_HALF_EVEN, Decimal, localcontext

from app.domain.money import MAX_FRACTION_DIGITS, MONEY_CONTEXT

BUY = "BUY"
SELL = "SELL"
TRANSFER_IN = "TRANSFER_IN"

ZERO = Decimal(0)
ONE = Decimal(1)
HUNDRED = Decimal(100)
_MONEY_STEP = Decimal(1).scaleb(-MAX_FRACTION_DIGITS)  # 1e-18: NUMERIC(38, 18)'s last digit
_PERCENT_STEP = Decimal("0.01")


@dataclass(frozen=True, slots=True)
class Entry:
    """One transaction, as the arithmetic needs it."""

    id: str
    coin_id: str
    type: str
    amount: Decimal  # coins, > 0
    price: Decimal  # per coin, in the transaction's currency
    fee: Decimal  # in the transaction's currency
    executed_at: datetime
    # Converts the transaction's money into the report currency (1 when it
    # IS the report currency, and for balance checks where money is ignored).
    factor: Decimal = ONE

    @property
    def is_inflow(self) -> bool:
        return self.type != SELL


def replay_order(entry: Entry) -> tuple:
    if entry.is_inflow:
        rank = 0
    else:
        rank = 1
    return (entry.executed_at, rank, entry.id)


@dataclass(slots=True)
class Lot:
    entry_id: str
    acquired_at: datetime
    amount: Decimal  # coins left in it
    cost: Decimal  # what those coins cost, in the report currency


@dataclass(slots=True)
class Position:
    coin_id: str
    amount: Decimal = ZERO
    realized: Decimal = ZERO
    lots: list[Lot] = field(default_factory=list)
    transactions: int = 0

    @property
    def cost_basis(self) -> Decimal:
        """What the coins still held cost (the open lots), in the report currency."""
        with localcontext(MONEY_CONTEXT):
            total = ZERO
            for lot in self.lots:
                total = total + lot.cost
            return total

    @property
    def average_cost(self) -> Decimal | None:
        """Cost basis per coin; None when nothing is held (a closed position)."""
        if self.amount == 0:
            return None
        with localcontext(MONEY_CONTEXT):
            return self.cost_basis / self.amount


class Oversold(Exception):
    """A sale of more coins than were held at that moment."""

    def __init__(self, coin_id: str, entry_id: str, executed_at: datetime, held: Decimal, selling: Decimal):
        self.coin_id = coin_id
        self.entry_id = entry_id
        self.executed_at = executed_at
        self.held = held
        self.selling = selling
        super().__init__(f"{coin_id}: selling {selling} at {executed_at.isoformat()} with only {held} held")

    @property
    def short_by(self) -> Decimal:
        with localcontext(MONEY_CONTEXT):
            return self.selling - self.held


def replay(entries: list[Entry]) -> dict[str, Position]:
    """
    Every transaction in replay order -> one Position per coin.
    Raises Oversold at the first sale that takes more than was held.
    """
    positions: dict[str, Position] = {}
    with localcontext(MONEY_CONTEXT):
        for entry in sorted(entries, key=replay_order):
            position = positions.get(entry.coin_id)
            if position is None:
                position = Position(entry.coin_id)
                positions[entry.coin_id] = position
            position.transactions = position.transactions + 1
            if entry.is_inflow:
                cost = (entry.price * entry.amount + entry.fee) * entry.factor
                position.lots.append(Lot(entry.id, entry.executed_at, entry.amount, cost))
                position.amount = position.amount + entry.amount
            else:
                _sell(position, entry)
    return positions


def _sell(position: Position, entry: Entry) -> None:
    if entry.amount > position.amount:
        raise Oversold(entry.coin_id, entry.id, entry.executed_at, position.amount, entry.amount)
    remaining = entry.amount
    sold_cost = ZERO
    while remaining > 0:
        lot = position.lots[0]
        if lot.amount <= remaining:
            # The whole lot goes: exactly its cost, no rounding left behind.
            sold_cost = sold_cost + lot.cost
            remaining = remaining - lot.amount
            position.lots.pop(0)
        else:
            part = lot.cost * remaining / lot.amount
            lot.cost = lot.cost - part
            lot.amount = lot.amount - remaining
            sold_cost = sold_cost + part
            remaining = ZERO
    proceeds = (entry.price * entry.amount - entry.fee) * entry.factor
    position.realized = position.realized + proceeds - sold_cost
    position.amount = position.amount - entry.amount


def check_balances(entries: list[Entry]) -> None:
    """Raises Oversold if the ledger ever goes below zero (money ignored: amounts only)."""
    replay(entries)


# --------------------------------------------------------------------------- valuing


@dataclass(frozen=True, slots=True)
class PositionValue:
    """A position at today's price, in the report currency. Price-dependent fields are None without a price."""

    price: Decimal | None
    value: Decimal | None
    unrealized: Decimal | None
    unrealized_pct: Decimal | None  # None also when the cost basis is 0 (an airdrop: no percentage of nothing)
    value_24h_ago: Decimal | None


def value_position(position: Position, price: Decimal | None, change_24h_pct: Decimal | None) -> PositionValue:
    if price is None:
        return PositionValue(None, None, None, None, None)
    with localcontext(MONEY_CONTEXT):
        value = position.amount * price
        cost_basis = position.cost_basis
        unrealized = value - cost_basis
        unrealized_pct = None
        if cost_basis > 0:
            unrealized_pct = unrealized / cost_basis * HUNDRED
        value_24h_ago = None
        if change_24h_pct is not None:
            factor = ONE + change_24h_pct / HUNDRED
            # A coin reported "down 100 %" would divide by zero: no 24 h figure for it.
            if factor > 0:
                value_24h_ago = value / factor
        return PositionValue(price, value, unrealized, unrealized_pct, value_24h_ago)


def money(value: Decimal) -> Decimal:
    """Round to the column's 18 decimal places (what the wire can carry), half to even."""
    with localcontext(MONEY_CONTEXT):
        return value.quantize(_MONEY_STEP, rounding=ROUND_HALF_EVEN)


def percent(value: Decimal) -> Decimal:
    """12.3456 -> 12.35: a percentage for people."""
    with localcontext(MONEY_CONTEXT):
        return value.quantize(_PERCENT_STEP, rounding=ROUND_HALF_EVEN)
