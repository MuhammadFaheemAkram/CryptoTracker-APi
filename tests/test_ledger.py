"""
Phase 6B, the ledger's arithmetic (app/domain/ledger.py), pure: FIFO lots,
realized and unrealized profit, fees, the replay order, oversells at any
moment, and properties that must hold for ANY ledger (Hypothesis).
"""

from datetime import UTC, datetime, timedelta
from decimal import Decimal, localcontext

import pytest
from hypothesis import given, settings as hypothesis_settings, strategies as st

from app.domain.money import MONEY_CONTEXT
from app.domain.ledger import (
    BUY,
    SELL,
    TRANSFER_IN,
    Entry,
    Oversold,
    money,
    percent,
    replay,
    value_position,
)

T0 = datetime(2026, 1, 1, tzinfo=UTC)
D = Decimal


def entry(n: int, kind: str, amount: str, price: str = "0", fee: str = "0", coin: str = "bitcoin",
          at: datetime | None = None, factor: str = "1") -> Entry:
    return Entry(f"{n:04d}", coin, kind, D(amount), D(price), D(fee), at or T0 + timedelta(days=n), D(factor))


def test_fifo_sells_the_oldest_lots_first():
    """The module docstring's example."""
    positions = replay([
        entry(1, BUY, "1", "30000"),
        entry(2, BUY, "1", "40000"),
        entry(3, SELL, "1.5", "50000"),
    ])
    bitcoin = positions["bitcoin"]
    assert bitcoin.amount == D("0.5")
    assert bitcoin.realized == D("25000")  # 75,000 - (30,000 + 20,000)
    assert bitcoin.cost_basis == D("20000")
    assert bitcoin.average_cost == D("40000")
    assert len(bitcoin.lots) == 1 and bitcoin.lots[0].entry_id == "0002"


def test_fees_raise_the_cost_and_lower_the_proceeds():
    positions = replay([
        entry(1, BUY, "2", "100", fee="10"),     # cost 210: 105 per coin
        entry(2, SELL, "1", "200", fee="4"),     # proceeds 196, cost 105
    ])
    assert positions["bitcoin"].realized == D("91")
    assert positions["bitcoin"].cost_basis == D("105")


def test_a_transfer_in_opens_a_lot_at_its_stated_price_and_an_airdrop_costs_nothing():
    positions = replay([
        entry(1, TRANSFER_IN, "3", "0", coin="airdrop-coin"),
        entry(2, SELL, "1", "5", coin="airdrop-coin"),
    ])
    coin = positions["airdrop-coin"]
    assert coin.cost_basis == 0 and coin.realized == D("5")
    figures = value_position(coin, D("6"), None)
    assert figures.value == D("12") and figures.unrealized == D("12")
    assert figures.unrealized_pct is None  # no percentage of nothing (the apps showed "∞%")


def test_selling_everything_leaves_no_dust():
    """Thirds can't be exact; a lot sold completely gives up exactly its remaining cost."""
    positions = replay([
        entry(1, BUY, "3", "100"),
        entry(2, SELL, "1", "100"),
        entry(3, SELL, "1", "100"),
        entry(4, SELL, "1", "100"),
    ])
    bitcoin = positions["bitcoin"]
    assert bitcoin.amount == 0 and bitcoin.lots == [] and bitcoin.cost_basis == 0
    assert bitcoin.realized == 0
    assert bitcoin.average_cost is None


def test_a_partly_sold_lot_keeps_its_cost_in_proportion():
    positions = replay([entry(1, BUY, "3", "10", fee="1"), entry(2, SELL, "1", "10")])  # cost 31 for 3
    lot = positions["bitcoin"].lots[0]
    assert lot.amount == 2
    assert money(lot.cost) == money(D(62) / 3)


def test_selling_more_than_held_says_which_sale_and_by_how_much():
    with pytest.raises(Oversold) as caught:
        replay([entry(1, BUY, "1.5"), entry(2, SELL, "1"), entry(3, SELL, "1")])
    assert caught.value.entry_id == "0003"
    assert caught.value.held == D("0.5") and caught.value.short_by == D("0.5")


def test_the_balance_must_hold_at_every_moment_not_just_at_the_end():
    """A sale BEFORE the buy fails, although the totals (buy 1, sell 1) balance."""
    with pytest.raises(Oversold):
        replay([entry(2, BUY, "1"), entry(1, SELL, "1")])


def test_at_the_same_instant_coins_come_in_before_they_go_out():
    same = T0
    positions = replay([entry(1, SELL, "1", at=same), entry(2, BUY, "1", at=same)])
    assert positions["bitcoin"].amount == 0


def test_coins_are_independent():
    positions = replay([entry(1, BUY, "1", coin="bitcoin"), entry(2, BUY, "5", coin="ethereum")])
    assert positions["bitcoin"].amount == 1 and positions["ethereum"].amount == 5
    with pytest.raises(Oversold):
        replay([entry(1, BUY, "1", coin="bitcoin"), entry(2, SELL, "1", coin="ethereum")])


def test_the_factor_converts_every_amount_of_money():
    """A euro buy (factor: euros -> dollars) and a dollar sale, reported in dollars."""
    positions = replay([
        entry(1, BUY, "1", "40000", fee="10", factor="1.1"),  # 40,010 EUR = 44,011 USD
        entry(2, SELL, "1", "50000"),
    ])
    assert positions["bitcoin"].realized == D("5989")


def test_valuing_a_position():
    positions = replay([entry(1, BUY, "2", "100")])
    figures = value_position(positions["bitcoin"], D("150"), D("25"))
    assert figures.value == D("300") and figures.unrealized == D("100")
    assert percent(figures.unrealized_pct) == D("50.00")
    assert figures.value_24h_ago == D("240")  # 300 / 1.25
    assert value_position(positions["bitcoin"], None, None).value is None
    # "down 100 %" would divide by zero: no 24 h figure.
    assert value_position(positions["bitcoin"], D("150"), D("-100")).value_24h_ago is None


def test_the_precision_is_not_pythons_28_digits():
    """
    A price with 31 significant digits (13 before the point, 18 after: the
    column allows 38). Python's default 28-digit context would round the
    lot's cost on the first multiplication.
    """
    positions = replay([entry(1, BUY, "3", "1000000000000.000000000000000001"), entry(2, SELL, "1", "1")])
    assert positions["bitcoin"].cost_basis == D("2000000000000.000000000000000002")


# ------------------------------------------------------------------ properties

amounts = st.decimals(min_value=D("0.000001"), max_value=D("1000"), places=6)
prices = st.decimals(min_value=D("0"), max_value=D("100000"), places=2)


@st.composite
def ledgers(draw):
    """A random ledger that never oversells: sales take a fraction of what's held."""
    entries = []
    held = D(0)
    for n in range(draw(st.integers(min_value=1, max_value=25))):
        if held > 0 and draw(st.booleans()):
            fraction = draw(st.decimals(min_value=D("0.01"), max_value=D("1"), places=2))
            amount = (held * fraction).quantize(D("0.000001"))
            if amount <= 0 or amount > held:
                continue
            held = held - amount
            entries.append(entry(n, SELL, str(amount), str(draw(prices)), str(draw(prices) / 100)))
        else:
            amount = draw(amounts)
            held = held + amount
            kind = draw(st.sampled_from([BUY, TRANSFER_IN]))
            entries.append(entry(n, kind, str(amount), str(draw(prices)), str(draw(prices) / 100)))
    return entries


@hypothesis_settings(max_examples=300, deadline=None)
@given(ledgers())
def test_money_is_conserved(entries):
    """
    Whatever happens: everything paid = the cost still held + the cost of
    what was sold, and realized = proceeds - the cost of what was sold.

    The test's own sums need MONEY_CONTEXT too: with Python's default 28
    digits, Hypothesis found a ledger where THE TEST was off in the 27th
    digit (-100000009.258405497492320457 vs ...458), the very trap
    app/domain/money.py describes.
    """
    positions = replay(entries)
    bitcoin = positions["bitcoin"]
    with localcontext(MONEY_CONTEXT):
        check_conservation(entries, bitcoin)


def check_conservation(entries, bitcoin):
    paid = D(0)
    proceeds = D(0)
    amount = D(0)
    for item in entries:
        if item.type == SELL:
            proceeds = proceeds + item.price * item.amount - item.fee
            amount = amount - item.amount
        else:
            paid = paid + item.price * item.amount + item.fee
            amount = amount + item.amount
    sold_cost = paid - bitcoin.cost_basis
    assert bitcoin.amount == amount
    assert money(bitcoin.realized) == money(proceeds - sold_cost)
    assert bitcoin.cost_basis >= 0
    lots_amount = sum((lot.amount for lot in bitcoin.lots), D(0))
    assert lots_amount == bitcoin.amount


@hypothesis_settings(max_examples=200, deadline=None)
@given(ledgers(), st.randoms())
def test_the_order_entries_arrive_in_doesnt_matter(entries, random):
    shuffled = list(entries)
    random.shuffle(shuffled)
    first = replay(entries)["bitcoin"]
    second = replay(shuffled)["bitcoin"]
    assert (first.amount, first.realized, first.cost_basis) == (second.amount, second.realized, second.cost_basis)
