"""
The quote hub's rules (app/stream/hub.py), without Redis or sockets: who
hears about which coin, conflation, batch numbers and gaps, resyncs, stale
quotes pushed with time, the drain.
"""

import json
from datetime import timedelta

from app.market.snapshot import Snapshot
from app.stream.hub import Listener, QuoteHub
from tests.conftest import FROZEN_NOW


def entry(coin_id: str, price: str, seconds_old: float = 0, source: str = "coinbase") -> dict:
    moment = FROZEN_NOW - timedelta(seconds=seconds_old)
    return {
        "coinId": coin_id,
        "price": price,
        "change24hPct": 1.0,
        "source": source,
        "updatedAt": moment.strftime("%Y-%m-%dT%H:%M:%S.") + f"{moment.microsecond // 1000:03d}Z",
    }


def market_hub() -> QuoteHub:
    hub = QuoteHub()
    hub.load(Snapshot(seq=10, quotes={"bitcoin": entry("bitcoin", "100"), "solana": entry("solana", "50"), "tron": entry("tron", "0.3")}))
    return hub


def phone(hub: QuoteHub, coins: frozenset[str] | None, ip: str = "1.2.3.4") -> Listener:
    listener = Listener(ip)
    hub.add(listener)
    hub.subscribe(listener, coins, 1000)
    return listener


def test_a_subscribe_returns_exactly_the_state_as_of_its_seq_and_reports_unknown_coins():
    hub = market_hub()
    listener = Listener("1.2.3.4")
    hub.add(listener)
    seq, fragments, unknown = hub.subscribe(listener, frozenset({"bitcoin", "nope"}), 2000)
    assert seq == 10
    assert [json.loads(text)["coinId"] for text in fragments] == ["bitcoin"]
    assert unknown == ["nope"]
    assert (listener.coins, listener.throttle_ms) == (frozenset({"bitcoin"}), 2000)
    seq, fragments, unknown = hub.subscribe(listener, None, 1000)  # "all"
    assert [json.loads(text)["coinId"] for text in fragments] == ["bitcoin", "solana", "tron"]


def test_a_batch_reaches_only_the_phones_watching_a_coin_that_moved():
    hub = market_hub()
    bitcoin_only = phone(hub, frozenset({"bitcoin"}))
    everything = phone(hub, None)
    nothing_moved_for = phone(hub, frozenset({"tron"}))
    hub.handle_batch({"seq": 11, "quotes": [entry("bitcoin", "101"), entry("solana", "51")]})
    assert bitcoin_only.changed_coins == {"bitcoin"}
    assert everything.changed_coins == {"bitcoin", "solana"}
    assert nothing_moved_for.changed_coins == set()
    assert hub.seq == 11


def test_forty_moves_while_a_phone_is_busy_are_one_change_with_the_latest_price():
    hub = market_hub()
    listener = phone(hub, frozenset({"bitcoin"}))
    for step in range(40):
        hub.handle_batch({"seq": 11 + step, "quotes": [entry("bitcoin", str(100 + step))]})
    assert listener.changed_coins == {"bitcoin"}  # a set entry, not 40 queued quotes
    assert json.loads(hub.fragment("bitcoin", FROZEN_NOW))["price"] == "139"


def test_old_or_repeated_batches_are_ignored_and_a_jump_asks_for_a_resync():
    hub = market_hub()
    hub.handle_batch({"seq": 10, "quotes": [entry("bitcoin", "1")]})  # already in the snapshot
    hub.handle_batch({"seq": 9, "quotes": [entry("bitcoin", "1")]})
    assert hub.entries["bitcoin"]["price"] == "100" and hub.batches == 0
    hub.handle_batch({"seq": 13, "quotes": [entry("bitcoin", "102")]})  # 11 and 12 were lost
    assert (hub.gaps, hub._resync_needed, hub.seq) == (1, True, 13)
    hub.handle_batch({"seq": "14", "quotes": []})  # malformed: ignored
    assert hub.seq == 13


def test_a_resync_tells_phones_only_about_what_changed_meanwhile():
    hub = market_hub()
    listener = phone(hub, None)
    moved = hub.load(Snapshot(seq=20, quotes={"bitcoin": entry("bitcoin", "100"), "solana": entry("solana", "55"), "tron": entry("tron", "0.3")}))
    assert moved == 1
    assert listener.changed_coins == {"solana"}
    assert hub.seq == 20


def test_a_quote_turning_stale_is_pushed_once_and_only_for_its_own_moment():
    hub = QuoteHub()
    hub.load(Snapshot(seq=1, quotes={"bitcoin": entry("bitcoin", "100", seconds_old=59), "tron": entry("tron", "0.3", 59, "coingecko")}))
    listener = phone(hub, None)
    assert hub.check_stale(FROZEN_NOW) == 0
    assert hub.check_stale(FROZEN_NOW + timedelta(seconds=2)) == 1  # Bitcoin: 61 s > 60 s; Tron is polled: 180 s
    assert listener.changed_coins == {"bitcoin"}
    assert json.loads(hub.fragment("bitcoin", FROZEN_NOW + timedelta(seconds=2)))["stale"] is True
    assert hub.check_stale(FROZEN_NOW + timedelta(seconds=3)) == 0  # told once
    # A newer quote replaced the one that was about to turn stale: its old moment is skipped.
    hub.handle_batch({"seq": 2, "quotes": [entry("tron", "0.31", seconds_old=170, source="coingecko")]})
    hub.handle_batch({"seq": 3, "quotes": [entry("tron", "0.32", seconds_old=0, source="coingecko")]})
    assert hub.check_stale(FROZEN_NOW + timedelta(seconds=15)) == 0


def test_unsubscribe_stops_the_changes_and_remove_frees_the_place():
    hub = market_hub()
    first = phone(hub, frozenset({"bitcoin"}), ip="9.9.9.9")
    second = phone(hub, None, ip="9.9.9.9")
    assert (hub.count, hub.count_for_ip("9.9.9.9")) == (2, 2)
    hub.unsubscribe(first)
    hub.handle_batch({"seq": 11, "quotes": [entry("bitcoin", "101")]})
    assert first.changed_coins == set() and second.changed_coins == {"bitcoin"}
    hub.remove(second)
    hub.remove(second)  # twice is harmless
    hub.handle_batch({"seq": 12, "quotes": [entry("bitcoin", "102")]})
    assert (hub.count, hub.count_for_ip("9.9.9.9")) == (1, 1)


def test_the_drain_closes_every_phone_with_its_own_random_delay(monkeypatch):
    from app.core.config import settings

    monkeypatch.setattr(settings, "stream_reconnect_min_ms", 1000)
    monkeypatch.setattr(settings, "stream_reconnect_max_ms", 10_000)
    hub = market_hub()
    phones = [phone(hub, None) for _ in range(50)]
    hub.drain("server_restart")
    assert hub.draining
    delays = {listener.retry_ms for listener in phones}
    assert all(listener.closed_reason == "server_restart" for listener in phones)
    assert all(1000 <= delay <= 10_000 for delay in delays) and len(delays) > 40  # spread out


def test_a_fragment_is_built_once_and_rebuilt_when_the_quote_or_its_staleness_changes():
    hub = market_hub()
    first = hub.fragment("bitcoin", FROZEN_NOW)
    assert hub.fragment("bitcoin", FROZEN_NOW) is first  # the same object: built once
    hub.handle_batch({"seq": 11, "quotes": [entry("bitcoin", "101")]})
    assert hub.fragment("bitcoin", FROZEN_NOW) is not first


async def test_wait_empty_returns_when_the_last_phone_has_left_or_after_its_limit():
    import asyncio

    hub = market_hub()
    listener = phone(hub, None)
    loop = asyncio.get_running_loop()
    loop.call_later(0.1, hub.remove, listener)
    started = loop.time()
    await hub.wait_empty(2)
    assert 0.08 <= loop.time() - started < 0.5  # as soon as the last one left, not the full 2 s

    phone(hub, None)  # one that never leaves
    started = loop.time()
    await hub.wait_empty(0.3)
    assert loop.time() - started >= 0.3  # uvicorn gets the signal after the limit anyway
