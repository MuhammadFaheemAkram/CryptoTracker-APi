"""
The alert book (app/domain/alert_book.py): pure, no database. The last test
compares it with the obvious slow version on thousands of random markets.
"""

import uuid
from decimal import Decimal

from hypothesis import given, settings
from hypothesis import strategies as st

from app.domain.alert_book import AlertBook, Ladder, WatchedAlert
from app.domain.alert_messages import alert_message, format_money, format_percent
from app.domain.alert_book import Firing

USD = {"USD": Decimal(1)}
USER = uuid.uuid4()


def alert(kind: str, target: str, currency: str | None = "USD", repeat: bool = False, armed: bool = True,
          version: int = 1, status: str = "ACTIVE", coin_id: str = "bitcoin", alert_id: uuid.UUID | None = None) -> WatchedAlert:
    if kind.startswith("CHANGE"):
        currency = None
    return WatchedAlert(
        id=alert_id or uuid.uuid4(), version=version, user_id=USER, coin_id=coin_id, kind=kind,
        target=Decimal(target), currency=currency, repeat=repeat, status=status, armed=armed,
        coin_name="Bitcoin", coin_symbol="BTC",
    )


def check(book: AlertBook, price: str, pct: str = "0", rates=USD, coin_id: str = "bitcoin"):
    return book.check(coin_id, Decimal(price), Decimal(pct), rates)


def fired_targets(crossings) -> list[str]:
    targets = []
    for firing in crossings.fired:
        targets.append(str(firing.alert.target))
    return sorted(targets)


def test_ladder_takes_prefixes_and_suffixes_and_removes_by_id():
    ladder = Ladder()
    a, b, c = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    ladder.add(Decimal(5), a)
    ladder.add(Decimal(1), b)
    ladder.add(Decimal(5), c)
    assert ladder.levels == [1, 5, 5]
    assert ladder.remove(Decimal(5), c) is True
    assert ladder.remove(Decimal(5), c) is False
    assert ladder.take_at_least(Decimal(5)) == [a]
    assert ladder.take_at_most(Decimal(0)) == []
    assert ladder.take_at_most(Decimal(1)) == [b]
    assert len(ladder) == 0


def test_a_jump_fires_every_level_it_passes_and_each_only_once():
    book = AlertBook()
    for target in ["101", "102", "110"]:
        book.put(alert("PRICE_ABOVE", target))
    book.put(alert("PRICE_BELOW", "90"))
    assert fired_targets(check(book, "100")) == []
    assert fired_targets(check(book, "105")) == ["101", "102"]  # 100 -> 105 in one tick: both
    assert fired_targets(check(book, "105")) == []  # gone from the ladders: never twice
    assert fired_targets(check(book, "110")) == ["110"]  # exactly AT the target counts
    assert fired_targets(check(book, "80")) == ["90"]
    assert book.counts() == {"armed": 0, "waiting": 0, "pending": 4}


def test_a_price_is_judged_in_the_alerts_own_currency():
    book = AlertBook()
    book.put(alert("PRICE_ABOVE", "90", currency="EUR"))
    book.put(alert("PRICE_ABOVE", "100", currency="USD"))
    assert fired_targets(check(book, "99", rates={"USD": Decimal(1)})) == []  # no EUR rate yet: not judged
    rates = {"USD": Decimal(1), "EUR": Decimal("0.9")}
    assert fired_targets(check(book, "99", rates=rates)) == []  # 99 × 0.9 = 89.1 €
    crossings = check(book, "101", rates=rates)  # 90.9 € and 101 $
    assert fired_targets(crossings) == ["100", "90"]
    values = {}
    for firing in crossings.fired:
        values[firing.alert.currency] = firing.value
    assert values == {"EUR": Decimal("90.9"), "USD": Decimal("101")}


def test_change_alerts_watch_the_24h_percentage_both_ways():
    book = AlertBook()
    book.put(alert("CHANGE_UP", "5"))
    book.put(alert("CHANGE_DOWN", "5"))
    assert fired_targets(check(book, "100", pct="4.99")) == []
    assert fired_targets(check(book, "100", pct="-4.99")) == []
    assert fired_targets(check(book, "100", pct="5.00")) == ["5"]
    crossings = check(book, "100", pct="-7.25")
    assert [crossings.fired[0].alert.kind, crossings.fired[0].value] == ["CHANGE_DOWN", Decimal("-7.25")]


def test_a_repeating_alert_rearms_only_past_the_margin():
    book = AlertBook()
    original = alert("PRICE_ABOVE", "100", repeat=True)
    book.put(original)
    assert fired_targets(check(book, "100")) == ["100"]
    # The database confirmed the firing: version 2, waiting to re-arm.
    book.put(WatchedAlert(**{**_fields(original), "version": 2, "armed": False}))
    assert book.counts()["waiting"] == 1
    assert check(book, "99.6").rearmed == []  # wobbling on the line: 0.4 % back is not enough
    assert check(book, "101").fired == []  # and it can't fire while waiting
    rearmed = check(book, "99.5").rearmed  # 0.5 % below 100
    assert [a.id for a in rearmed] == [original.id]
    book.put(WatchedAlert(**{**_fields(original), "version": 3, "armed": True}))
    assert fired_targets(check(book, "100.01")) == ["100"]


def test_a_falling_repeating_change_alert_rearms_one_point_back():
    book = AlertBook()
    original = alert("CHANGE_DOWN", "5", repeat=True, armed=False, version=2)
    book.put(original)
    assert check(book, "1", pct="-4.01").rearmed == []
    assert len(check(book, "1", pct="-4.00").rearmed) == 1


def test_versions_never_go_back_and_a_pending_alert_stays_out_of_its_ladder():
    book = AlertBook()
    first = alert("PRICE_ABOVE", "100", version=3)
    book.put(first)
    assert book.put(WatchedAlert(**{**_fields(first), "version": 2, "target": Decimal(50)})) is False
    assert fired_targets(check(book, "100")) == ["100"]  # now PENDING
    # The sync re-reads the same version (the firing isn't committed yet):
    assert book.put(first) is False
    assert fired_targets(check(book, "200")) == []  # not fired a second time
    # The database refused (edited meanwhile): forgotten, unless newer is known.
    book.forget_if_version(first.id, 3)
    assert len(book) == 0


def test_a_refusal_for_an_old_version_keeps_the_newer_one():
    book = AlertBook()
    first = alert("PRICE_ABOVE", "100", version=1)
    book.put(first)
    check(book, "100")  # pending at version 1
    edited = WatchedAlert(**{**_fields(first), "version": 2, "target": Decimal(150)})
    assert book.put(edited) is True  # the person changed the target meanwhile
    book.forget_if_version(first.id, 1)  # the database refuses version 1's firing
    assert book.get(first.id) == edited
    assert fired_targets(check(book, "149")) == []
    assert fired_targets(check(book, "150")) == ["150"]


def test_paused_and_triggered_alerts_leave_the_book():
    book = AlertBook()
    first = alert("PRICE_BELOW", "10")
    book.put(first)
    book.put(WatchedAlert(**{**_fields(first), "version": 2, "status": "PAUSED"}))
    assert len(book) == 0
    assert check(book, "1").fired == []
    assert book.coins() == set()


def test_the_message_says_what_happened_in_the_alerts_currency():
    euro = alert("PRICE_ABOVE", "65000", currency="EUR")
    title, body, data = alert_message(Firing(euro, Decimal("65120.4049")), Decimal("70000"), 3.1234)
    assert title == "Bitcoin above €65,000"
    assert body == "BTC is at €65,120.40 (+3.12% in 24 h)."
    assert data["value"] == "65120.4049" and data["target"] == "65000" and data["change24hPct"] == 3.12
    falling = alert("CHANGE_DOWN", "7.5")
    title, body, data = alert_message(Firing(falling, Decimal("-8.01")), Decimal("0.00001234567"), -8.01)
    assert title == "Bitcoin down 7.5% in 24 h"
    assert body == "BTC is at $0.00001235 (-8.01% in 24 h)."
    assert data["targetPct"] == 7.5 and data["value"] is None
    assert format_money(Decimal("1234567.891"), "JPY") == "¥1,234,568"
    assert format_money(Decimal("0"), "USD") == "$0"
    assert format_percent(-0.004) == "+0%"


def _fields(watched: WatchedAlert) -> dict:
    return {
        "id": watched.id, "version": watched.version, "user_id": watched.user_id, "coin_id": watched.coin_id,
        "kind": watched.kind, "target": watched.target, "currency": watched.currency, "repeat": watched.repeat,
        "status": watched.status, "armed": watched.armed, "coin_name": watched.coin_name,
        "coin_symbol": watched.coin_symbol,
    }


# --- The book against the obvious slow version ---------------------------------------

KINDS = st.sampled_from(["PRICE_ABOVE", "PRICE_BELOW", "CHANGE_UP", "CHANGE_DOWN"])
LEVELS = st.integers(min_value=1, max_value=200)


@settings(max_examples=300, deadline=None)
@given(
    specs=st.lists(st.tuples(KINDS, LEVELS, st.sampled_from(["bitcoin", "ethereum"])), min_size=1, max_size=40),
    moves=st.lists(st.tuples(st.sampled_from(["bitcoin", "ethereum"]), st.integers(0, 220), st.integers(-60, 60)), max_size=40),
)
def test_the_book_fires_exactly_what_checking_every_alert_would(specs, moves):
    """
    The slow version: on every price, look at EVERY alert; one-time alerts
    fire the first time their condition holds. The book must fire the same
    alerts, at the same price, in the same order of prices.
    """
    book = AlertBook()
    alerts = []
    for kind, level, coin_id in specs:
        watched = alert(kind, str(level), coin_id=coin_id)
        alerts.append(watched)
        book.put(watched)
    done = set()
    for coin_id, price, pct in moves:
        expected = set()
        for watched in alerts:
            if watched.id in done or watched.coin_id != coin_id:
                continue
            value = Decimal(price) if watched.kind.startswith("PRICE") else Decimal(pct)
            met = {
                "PRICE_ABOVE": value >= watched.target,
                "PRICE_BELOW": value <= watched.target,
                "CHANGE_UP": value >= watched.target,
                "CHANGE_DOWN": value <= -watched.target,
            }[watched.kind]
            if met:
                expected.add(watched.id)
        got = set()
        for firing in book.check(coin_id, Decimal(price), Decimal(pct), USD).fired:
            got.add(firing.alert.id)
        assert got == expected
        done |= got
