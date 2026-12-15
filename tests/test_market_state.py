"""
MarketState (app/market/state.py): the leader's in-memory market. Pure, no I/O.
"""

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from app.market.state import REFRESH_SECONDS, LiveQuote, MarketState, change_pct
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
        quotes[coin_id] = LiveQuote(coin_id, Decimal("100"), 1.0, "simulated", at(0), at(0))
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
    assert state.apply(tick("newcoin", "2.6"), at(2))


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


# --- Phase 3: sources, repeats, jumps, re-sends ---------------------------------


def live_market(primary: str = "coinbase") -> MarketState:
    """Bitcoin at 100 from Coinbase at T0; Coinbase is its primary source."""
    quotes = {"bitcoin": LiveQuote("bitcoin", Decimal("100"), 1.0, "coinbase", at(0), at(0))}
    return MarketState(known_coins={"bitcoin"}, quotes=quotes, primary_sources={"bitcoin": primary})


def repeat(price: str, seconds: float) -> Tick:
    return Tick("bitcoin", Decimal(price), at(seconds), "coinbase", None, is_repeat=True)


def test_a_fallback_source_is_ignored_while_the_primary_is_fresh_and_used_once_it_is_stale():
    state = live_market()
    assert not state.apply(tick("bitcoin", "101", 30, source="coingecko"), at(30))
    assert state.ignored_fallback == 1
    # 61 s after Coinbase's last word: its price is stale, CoinGecko takes over.
    assert state.apply(tick("bitcoin", "101", 61, source="coingecko"), at(61))
    assert state.quotes["bitcoin"].source == "coingecko"
    # Coinbase is back: the primary always wins.
    assert state.apply(tick("bitcoin", "101.5", 62, source="coinbase"), at(62))
    assert state.quotes["bitcoin"].source == "coinbase"


def test_a_real_price_replaces_a_pretend_one_whatever_the_times():
    """
    Found live: Phase 2's simulated MATIC (dated December) refused CoinGecko's
    real price (MATIC's data stopped in February) as "older", forever.
    """
    quotes = {"matic-network": LiveQuote("matic-network", Decimal("0.39"), 1.0, "simulated", at(0), at(0))}
    state = MarketState(known_coins={"matic-network"}, quotes=quotes, primary_sources={"matic-network": "coingecko"})
    february = Tick("matic-network", Decimal("0.2131"), at(-300 * 24 * 3600), "coingecko", None)
    assert state.apply(february, at(1))  # older, and a 45 % move: applied at once anyway
    assert (state.quotes["matic-network"].price, state.quotes["matic-network"].source) == (Decimal("0.2131"), "coingecko")
    # From now on the usual rules: real vs real never goes back.
    assert not state.apply(Tick("matic-network", Decimal("0.3"), at(-301 * 24 * 3600), "coingecko", None), at(2))
    assert state.ignored_old == 1


def test_a_source_change_is_sent_even_when_the_price_is_the_same():
    """CoinGecko takes over at the very same price: phones must still learn the source changed."""
    state = live_market()
    state.take_publish_batch()
    assert state.apply(tick("bitcoin", "100", 61, source="coingecko"), at(61))
    assert state.quotes["bitcoin"].source == "coingecko"
    assert [quote.source for quote in state.take_publish_batch()] == ["coingecko"]


def test_a_repeat_keeps_a_quiet_coin_fresh_and_is_resent_every_15_seconds():
    state = live_market()
    state.take_publish_batch()
    assert not state.apply(repeat("100", 1), at(1))  # 1 s after the last sent version: nothing to send
    assert state.quotes["bitcoin"].quoted_at == at(1)
    assert state.take_publish_batch() == []
    assert state.apply(repeat("100", REFRESH_SECONDS), at(REFRESH_SECONDS))  # its age reaches the phones
    assert [quote.quoted_at for quote in state.take_publish_batch()] == [at(REFRESH_SECONDS)]
    assert not state.apply(repeat("100", REFRESH_SECONDS + 1), at(REFRESH_SECONDS + 1))
    assert state.refreshed == 1


def test_the_primarys_heartbeat_takes_a_coin_back_from_the_fallback():
    """
    Found live: CoinGecko took a quiet coin at start-up, Coinbase's snapshot
    ticker was older (ignored), and then every heartbeat repeated a price we
    didn't hold, so the coin stayed on the fallback until its next trade.
    """
    state = live_market()
    assert state.apply(tick("bitcoin", "100.4", 61, source="coingecko"), at(61))  # Coinbase was quiet
    assert state.quotes["bitcoin"].source == "coingecko"
    assert state.apply(repeat("100", 62), at(62))  # "Coinbase's last trade, 100, still stands"
    assert (state.quotes["bitcoin"].price, state.quotes["bitcoin"].source) == (Decimal("100"), "coinbase")
    assert state.primary_regained == 1
    # Back on the primary: its repeats only refresh again, and never move the price.
    assert not state.apply(repeat("100", 63), at(63))
    assert not state.apply(repeat("99", 64), at(64))
    assert state.quotes["bitcoin"].price == Decimal("100")


def test_a_primarys_heartbeat_still_passes_the_jump_filter():
    state = live_market()
    assert state.apply(tick("bitcoin", "100", 61, source="coingecko"), at(61))
    assert not state.apply(repeat("150", 62), at(62))  # 50 % away from a fresh price: held
    assert state.apply(repeat("150", 63), at(63))  # confirmed by Coinbase's next heartbeat
    assert (state.quotes["bitcoin"].price, state.quotes["bitcoin"].source) == (Decimal("150"), "coinbase")


def test_a_repeat_never_moves_a_price():
    state = live_market()
    assert not state.apply(repeat("250", 1), at(1))
    assert state.quotes["bitcoin"].price == Decimal("100")
    assert state.ignored_repeat == 1


def test_a_jump_is_held_and_dropped_when_the_next_tick_disagrees():
    state = live_market()
    state.take_publish_batch()
    assert not state.apply(tick("bitcoin", "50", 1, source="coinbase"), at(1))  # -50 %: held
    assert state.quotes["bitcoin"].price == Decimal("100")
    assert state.take_publish_batch() == []  # no phone ever saw 50
    assert state.apply(tick("bitcoin", "100.2", 2, source="coinbase"), at(2))
    assert state.quotes["bitcoin"].price == Decimal("100.2")
    assert (state.jumps_held, state.jumps_rejected, state.jumps_confirmed) == (1, 1, 0)


def test_a_jump_confirmed_by_the_next_real_tick_is_applied():
    state = live_market()
    assert not state.apply(tick("bitcoin", "80", 1, source="coinbase"), at(1))
    assert not state.apply(repeat("80", 2), at(2))  # the same trade again proves nothing
    assert state.apply(tick("bitcoin", "79.5", 3, source="coinbase"), at(3))
    assert state.quotes["bitcoin"].price == Decimal("79.5")
    assert (state.jumps_held, state.jumps_confirmed) == (1, 1)


def test_a_primary_jump_confirmed_by_the_fallback_keeps_the_primarys_price():
    """
    Found by the live-market test: Coinbase's jump, confirmed by CoinGecko's
    poll, used to leave CoinGecko's price in place, and Coinbase's heartbeats
    (repeats of ITS price) could never take a quiet coin back.
    """
    state = live_market()
    assert not state.apply(tick("bitcoin", "80", 1, source="coinbase"), at(1))  # held
    assert state.apply(tick("bitcoin", "79.9", 2, source="coingecko"), at(2))  # confirms it
    quote = state.quotes["bitcoin"]
    assert (quote.price, quote.source) == (Decimal("80"), "coinbase")  # the primary's price stands
    assert state.ignored_fallback == 1  # CoinGecko's own tick, judged after: refused
    assert state.apply(repeat("80", 20), at(20))  # and Coinbase's heartbeats keep it fresh


def test_after_a_stale_gap_any_price_is_believed_at_once():
    """An outage, or a seed price from months ago: there is no fresh price to protect."""
    state = live_market()
    assert state.apply(tick("bitcoin", "60", 120, source="coinbase"), at(120))
    assert state.quotes["bitcoin"].price == Decimal("60")
    assert state.jumps_held == 0


def test_a_small_move_is_never_held_and_a_wild_coin_gets_a_wider_limit():
    state = live_market()
    assert state.apply(tick("bitcoin", "104", 1, source="coinbase"), at(1))  # +4 %
    assert state.jump_limit("bitcoin") == pytest.approx(0.10)  # typical = 5 % of 4 % = 0.2 %; x 50 = 10 %
    for second in range(2, 40):
        price = "104" if second % 2 == 0 else "108"  # a coin swinging ~4 % every tick
        state.apply(tick("bitcoin", price, second, source="coinbase"), at(second))
    assert state.jump_limit("bitcoin") > 0.5
    assert state.jumps_held == 0


def test_a_tick_from_the_future_is_refused():
    state = live_market()
    assert not state.apply(tick("bitcoin", "101", 31, source="coinbase"), at(0))
    assert state.ignored_future == 1
    assert state.apply(tick("bitcoin", "101", 30, source="coinbase"), at(0))
