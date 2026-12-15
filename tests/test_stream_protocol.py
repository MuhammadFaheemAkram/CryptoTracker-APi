"""
The stream protocol's pure rules (app/stream/protocol.py): parsing what a
phone sends, and the exact text the server sends. No sockets, no Redis.
"""

import json

import pytest

from app.stream.protocol import (
    INVALID_COINS,
    INVALID_MESSAGE,
    INVALID_THROTTLE,
    TOO_MANY_COINS,
    Ping,
    ProtocolError,
    Subscribe,
    Unsubscribe,
    closing_message,
    parse_client_message,
    quote_fragment,
    quotes_message,
)

OPTIONS = [1000, 2000, 5000]


def parse(message) -> object:
    text = message if isinstance(message, str) else json.dumps(message)
    return parse_client_message(text, max_coins=3, throttle_options_ms=OPTIONS)


def refused(message) -> str:
    with pytest.raises(ProtocolError) as error:
        parse(message)
    return error.value.code


def test_a_subscribe_names_coins_or_all_and_one_of_the_apps_paces():
    assert parse({"type": "subscribe", "coins": ["bitcoin", "solana", "bitcoin"], "throttleMs": 2000}) == Subscribe(
        frozenset({"bitcoin", "solana"}), 2000
    )
    assert parse({"type": "subscribe", "coins": "all", "throttleMs": 1000}) == Subscribe(None, 1000)
    assert parse({"type": "subscribe", "coins": [], "throttleMs": 5000}) == Subscribe(frozenset(), 5000)


def test_a_subscribe_with_a_bad_pace_or_bad_coins_is_refused():
    assert refused({"type": "subscribe", "coins": "all", "throttleMs": 500}) == INVALID_THROTTLE
    assert refused({"type": "subscribe", "coins": "all", "throttleMs": "1000"}) == INVALID_THROTTLE
    assert refused({"type": "subscribe", "coins": "all", "throttleMs": True}) == INVALID_THROTTLE  # bool is an int in Python
    assert refused({"type": "subscribe", "coins": "all"}) == INVALID_THROTTLE
    assert refused({"type": "subscribe", "coins": "bitcoin", "throttleMs": 1000}) == INVALID_COINS
    assert refused({"type": "subscribe", "coins": ["Bitcoin"], "throttleMs": 1000}) == INVALID_COINS
    assert refused({"type": "subscribe", "coins": ["bit coin"], "throttleMs": 1000}) == INVALID_COINS
    assert refused({"type": "subscribe", "coins": [7], "throttleMs": 1000}) == INVALID_COINS
    assert refused({"type": "subscribe", "coins": ["a" * 65], "throttleMs": 1000}) == INVALID_COINS
    assert refused({"type": "subscribe", "coins": ["a", "b", "c", "d"], "throttleMs": 1000}) == TOO_MANY_COINS


def test_unsubscribe_ping_and_anything_else():
    assert parse({"type": "unsubscribe"}) == Unsubscribe()
    assert parse({"type": "ping"}) == Ping(None)
    assert parse({"type": "ping", "id": "a1"}) == Ping("a1")
    assert parse({"type": "ping", "id": 42}) == Ping(42)
    assert refused({"type": "ping", "id": {"x": 1}}) == INVALID_MESSAGE
    assert refused({"type": "ping", "id": "x" * 65}) == INVALID_MESSAGE
    assert refused({"type": "auth", "token": "…"}) == INVALID_MESSAGE  # Phase 7
    assert refused({"coins": "all"}) == INVALID_MESSAGE
    assert refused("not json") == INVALID_MESSAGE
    assert refused("[1, 2]") == INVALID_MESSAGE


def test_quotes_are_built_from_ready_made_fragments_and_are_valid_json():
    entry = {"coinId": "bitcoin", "price": "67240.5", "change24hPct": 2.41, "source": "coinbase", "updatedAt": "2026-12-13T12:00:30.000Z"}
    fragment = quote_fragment(entry, stale=False)
    assert json.loads(fragment) == {**entry, "stale": False}
    text = quotes_message("quotes", 1042, [fragment, quote_fragment(entry, stale=True)])
    body = json.loads(text)
    assert (body["type"], body["seq"], [q["stale"] for q in body["quotes"]]) == ("quotes", 1042, [False, True])
    assert json.loads(quotes_message("snapshot", None, [])) == {"type": "snapshot", "seq": None, "quotes": []}
    assert json.loads(closing_message("server_restart", 4321)) == {"type": "closing", "reason": "server_restart", "retryMs": 4321}
