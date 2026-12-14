"""
MarketState (app/market/state.py): the leader's in-memory market. Pure, no I/O.
"""

from datetime import UTC, datetime, timedelta
from decimal import Decimal

from app.market.state import LiveQuote, MarketState, change_pct
from app.market.ticks import Tick

T0 = datetime(2026, 12, 13, 12, 0, 0, tzinfo=UTC)


def at(seconds: float) -> datetime:
    return T0 + timedelta(seconds=seconds)


def tick(coin_id: str, price: str, seconds: float = 1, open_24h: str | None = None, source: str = "simulated") -> Tick:
    opening = None
    if open_24h is not None:
        opening = Decimal(open_24h)
    return Tick(coin_id=coin_id, price=Decimal(price), exchange_time=at(seconds), source=source, open_24h=opening)


def market(*coin_ids: str) -> MarketState:
    quotes = {}
    for coin_id in coin_ids:
        quotes[coin_id] = LiveQuote(coin_id, Decimal("100"), 1.0, "seed", at(0), at(0))
    return MarketState(known_coins=set(coin_ids), quotes=quotes)


def test_the_24h_change_comes_from_open_24h_and_the_price():
    assert change_pct(Decimal("110"), Decimal("100")) == 10.0
    assert change_pct(Decimal("67240.5"), Decimal("65658.33")) == 2.41
    state = market("bitcoin")
    assert state.apply(tick("bitcoin", "102", open_24h="100"), at(1.001))
    quote = state.quotes["bitcoin"]
    assert quote.price == Decimal("102")
    assert quote.change_24h_pct == 2.0
    assert quote.quoted_at == at(1)
    assert quote.received_at == at(1.001)
    assert quote.source == "simulated"


def test_without_open_24h_the_last_change_is_kept():
    state = market("bitcoin")
    state.apply(tick("bitcoin", "105"), at(1))
    assert state.quotes["bitcoin"].change_24h_pct == 1.0


def test_only_coins_that_moved_are_sent_and_each_only_once_with_its_latest_price():
    """CONFLATION: three Bitcoin ticks between two batches -> one entry, the last price."""
    state = market("bitcoin", "ethereum", "tether")
    state.take_publish_batch()  # start clean
    state.apply(tick("bitcoin", "101", 1), at(1))
    state.apply(tick("bitcoin", "102", 2), at(2))
    state.apply(tick("ethereum", "99", 2), at(2))
    state.apply(tick("bitcoin", "103", 3), at(3))
    batch = state.take_publish_batch()
    assert [(quote.coin_id, quote.price) for quote in batch] == [("bitcoin", Decimal("103")), ("ethereum", Decimal("99"))]
    assert state.take_publish_batch() == []


def test_an_unchanged_price_moves_the_time_but_sends_nothing():
    state = market("tether")
    assert not state.apply(tick("tether", "100", 5), at(5))
    assert state.take_publish_batch() == []
    assert state.quotes["tether"].quoted_at == at(5)
    assert state.unchanged == 1


def test_ticks_for_unknown_coins_bad_prices_or_the_past_are_ignored():
    state = market("bitcoin")
    assert not state.apply(tick("dogecoin-2", "1"), at(1))
    assert not state.apply(tick("bitcoin", "0"), at(1))
    assert not state.apply(tick("bitcoin", "-5"), at(1))
    assert state.apply(tick("bitcoin", "101", 10), at(10))
    assert not state.apply(tick("bitcoin", "99", 9), at(11))  # older than what we hold
    assert state.quotes["bitcoin"].price == Decimal("101")
    assert (state.ignored_unknown, state.ignored_bad_price, state.ignored_old) == (1, 2, 1)


def test_a_known_coin_without_a_quote_gets_its_first_one():
    state = MarketState(known_coins={"newcoin"})
    assert state.apply(tick("newcoin", "2.5", open_24h="2"), at(1))
    assert state.quotes["newcoin"].change_24h_pct == 25.0
    assert state.apply(tick("newcoin", "3"), at(2))


def test_a_failed_publish_puts_its_coins_back_and_sends_the_newer_price_next_time():
    state = market("bitcoin", "ethereum")
    state.take_publish_batch()
    state.apply(tick("bitcoin", "101", 1), at(1))
    failed = state.take_publish_batch()
    state.apply(tick("bitcoin", "105", 2), at(2))  # moves again while Redis is down
    state.return_publish_batch(failed)
    retry = state.take_publish_batch()
    assert [(quote.coin_id, quote.price) for quote in retry] == [("bitcoin", Decimal("105"))]


def test_publishing_and_saving_keep_separate_marks():
    state = market("bitcoin", "ethereum")
    state.take_publish_batch()
    state.take_persist_batch()
    state.apply(tick("bitcoin", "101", 1), at(1))
    assert len(state.take_publish_batch()) == 1
    state.apply(tick("ethereum", "98", 2), at(2))
    assert len(state.take_publish_batch()) == 1
    # The 5-second writer still sees BOTH, though Redis got them in two batches.
    assert [quote.coin_id for quote in state.take_persist_batch()] == ["bitcoin", "ethereum"]


def test_marking_everything_resends_the_whole_market():
    state = market("bitcoin", "ethereum", "tether")
    state.take_publish_batch()
    state.mark_all_for_publish()
    assert [quote.coin_id for quote in state.take_publish_batch()] == ["bitcoin", "ethereum", "tether"]
