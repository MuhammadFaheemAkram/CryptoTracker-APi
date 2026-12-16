"""
FUZZING THE STREAM PROTOCOL (Phase 8B). Schemathesis can't fuzz /v1/ws: a
WebSocket isn't a request and an answer, it's a conversation. So this file
fuzzes it with Hypothesis, in three layers:

  1. THE PARSER, alone: any text at all must become one of the four messages,
     or a ProtocolError with a DOCUMENTED code. Never another exception
     (which would end the phone's connection with no explanation).

  2. ONE REAL CONNECTION, MODEL-BASED: Hypothesis writes a random conversation
     (valid and broken subscribes, pings with odd ids, tokens good and bad,
     garbage text, binary frames), and a small MODEL of the protocol predicts
     the server's exact answer to each message. After each one, a ping with a
     unique id works as a barrier: everything before its pong is the answer.
     The connection must stay open through all of it, and the last subscribe
     must still deliver exactly the coins it asked for.

  3. MANY CONNECTIONS AT ONCE: phones change their subscriptions randomly and
     concurrently, then ONE market batch moves every coin: each phone must
     receive exactly its own coins. Then everyone leaves, and the hub's
     indexes (by coin, "all", by IP, by person) must be empty: no leaks.

The model is deliberately written apart from the parser (from
docs/STREAM_PROTOCOL.md), so a change to either that breaks the documented
protocol fails here.

Android analogy: a property-based test of a ViewModel's reducer (layer 1),
then an Espresso test driven by a random script (layer 2), then many
devices at once (layer 3).
"""

import asyncio
import json
import os
import string
from datetime import timedelta

import pytest
from hypothesis import HealthCheck, given, settings as hypothesis_settings, strategies as st

from app.core.config import settings
from app.core.database import get_session_factory
from app.core.security import create_access_token
from app.main import app
from app.stream.hub import get_quote_hub
from app.stream.protocol import ProtocolError, parse_client_message
from tests.conftest import TestSessionLocal, create_user
from tests.test_stream_live import COINS, Phone, Publisher, StreamServer, prices, quote

THROTTLES = [50, 1000, 2000, 5000]
MAX_COINS = 6  # small, so "too many coins" is reachable in a short message
DOCUMENTED_ERRORS = {"invalid_message", "invalid_coins", "invalid_throttle", "too_many_coins", "unknown_coins", "invalid_token"}
UNKNOWN_IDS = ["dogecoin", "not-listed", "zz-9"]  # valid-looking ids the market doesn't have

# How hard to fuzz the live server: 60 conversations in the normal suite,
# more on demand: STREAM_FUZZ_EXAMPLES=2000 .venv/bin/pytest tests/test_stream_fuzz.py
EXAMPLES = int(os.environ.get("STREAM_FUZZ_EXAMPLES", "60"))

# Hypothesis runs many examples inside ONE test (and one server): that is the
# point here, so the "function-scoped fixture" health check doesn't apply.
FUZZ = hypothesis_settings(
    max_examples=EXAMPLES,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow],
)


@pytest.fixture
async def publisher(redis) -> Publisher:
    publisher = Publisher(redis)
    await publisher.batch(*[quote(coin_id, "100") for coin_id in COINS])  # the market before the server starts
    return publisher


@pytest.fixture
async def server(publisher):
    server = StreamServer()
    await server.start()
    yield server
    await server.stop()


@pytest.fixture
async def person():
    """
    One real person per test: every Hypothesis example of the test shares it
    (the tables are emptied per TEST). The stream looks people up through its
    own session factory, pointed here at the test database.
    """
    app.dependency_overrides[get_session_factory] = lambda: TestSessionLocal
    user = await create_user("fuzz-person@example.com")
    yield {"id": str(user.id), "token": create_access_token(user.id, timedelta(minutes=30))}
    app.dependency_overrides.pop(get_session_factory, None)


@pytest.fixture
def fuzzable(monkeypatch):
    """No rate limit (the fuzzer sends hundreds of messages), a reachable coin limit, a fast pace."""
    monkeypatch.setattr(settings, "stream_messages_burst", 100_000)
    monkeypatch.setattr(settings, "stream_max_coins", MAX_COINS)
    monkeypatch.setattr(settings, "stream_throttle_options_ms", THROTTLES)
    monkeypatch.setattr(settings, "stream_heartbeat_seconds", 60)


# ------------------------------------------------------------------ strategies: values of every JSON type

json_scalars = st.one_of(
    st.none(),
    st.booleans(),
    st.integers(min_value=-(10**80), max_value=10**80),
    st.floats(allow_nan=False, allow_infinity=False),
    st.text(max_size=30),
)
json_values = st.recursive(
    json_scalars,
    lambda inner: st.one_of(st.lists(inner, max_size=4), st.dictionaries(st.text(max_size=8), inner, max_size=4)),
    max_leaves=12,
)
good_ids = st.sampled_from(COINS + UNKNOWN_IDS)
bad_ids = st.one_of(
    st.sampled_from(["Bitcoin", "BTC", "bit coin", "-bitcoin", "bitcoin-", "bit--coin", "", "x" * 65, "ビット"]),
    st.integers(),
    st.none(),
    st.lists(st.text(max_size=3), max_size=2),
)


# ------------------------------------------------------------------ the model: what the protocol promises


def expected_for_subscribe(coins, throttle) -> list[tuple]:
    """docs/STREAM_PROTOCOL.md, in the order the doc's rules apply."""
    if isinstance(throttle, bool) or not isinstance(throttle, int) or throttle not in THROTTLES:
        return [("error", "invalid_throttle")]
    if coins == "all":
        return [("snapshot", frozenset(COINS))]
    if not isinstance(coins, list):
        return [("error", "invalid_coins")]
    if len(coins) > MAX_COINS:
        return [("error", "too_many_coins")]
    for coin_id in coins:
        if not isinstance(coin_id, str) or coin_id not in COINS + UNKNOWN_IDS:
            return [("error", "invalid_coins")]
    answer = [("snapshot", frozenset(coins) & frozenset(COINS))]
    unknown = frozenset(coins) - frozenset(COINS)
    if unknown:
        answer.append(("error", "unknown_coins", unknown))
    return answer


def expected_for_ping(message: dict) -> list[tuple]:
    ping_id = message.get("id")
    if ping_id is None:
        return [("pong", None)]
    if isinstance(ping_id, bool) or not isinstance(ping_id, (str, int)) or len(str(ping_id)) > 64:
        return [("error", "invalid_message")]
    return [("pong", ping_id)]


@st.composite
def subscribes(draw):
    throttle = draw(st.one_of(st.sampled_from(THROTTLES), st.sampled_from(THROTTLES), json_scalars))
    coins = draw(
        st.one_of(
            st.lists(good_ids, max_size=MAX_COINS + 2),
            st.lists(st.one_of(good_ids, bad_ids), max_size=4),
            st.just("all"),
            json_scalars,
        )
    )
    message = {"type": "subscribe", "coins": coins, "throttleMs": throttle}
    return json.dumps(message), expected_for_subscribe(coins, throttle)


@st.composite
def pings(draw):
    message = {"type": "ping"}
    if draw(st.booleans()):
        # Ids around the 64-character line (mutation testing found the fuzz
        # rarely crossed it: Hypothesis likes short text, and 10**63 has
        # exactly 64 digits, which is still allowed).
        message["id"] = draw(
            st.one_of(
                json_scalars,
                st.text(min_size=63, max_size=66),
                st.integers(min_value=10**62, max_value=10**65),
                st.integers(max_value=-(10**62), min_value=-(10**65)),
            )
        )
    return json.dumps(message), expected_for_ping(message)


@st.composite
def auths(draw):
    token = draw(st.one_of(st.none(), st.just("VALID"), st.text(max_size=40), json_scalars, st.just("x" * 2049)))
    if token is None:
        return json.dumps({"type": "auth", "token": None}), [("authed", None)]
    if token == "VALID":
        return "VALID", [("authed", "PERSON")]  # filled in with a real token at send time
    # A non-empty string that isn't a JWT, an empty one, or not a string at all.
    return json.dumps({"type": "auth", "token": token}), [("error", "invalid_token")]


@st.composite
def garbage(draw):
    """Text that isn't a usable message: not JSON, not an object, or no known type."""
    kind = draw(st.sampled_from(["text", "json", "object"]))
    if kind == "text":
        text = draw(st.text(alphabet=string.printable + "ü€ ", min_size=1, max_size=60))
        try:
            parsed = json.loads(text)
        except ValueError:
            return text, [("error", "invalid_message")]
        if isinstance(parsed, dict) and parsed.get("type") in ("subscribe", "unsubscribe", "ping", "auth"):
            return '"not a message"', [("error", "invalid_message")]
        return text, [("error", "invalid_message")]
    if kind == "json":
        value = draw(json_values.filter(lambda value: not isinstance(value, dict)))
        return json.dumps(value), [("error", "invalid_message")]
    message = draw(st.dictionaries(st.text(max_size=8), json_values, max_size=3))
    message["type"] = draw(st.one_of(st.sampled_from(["Subscribe", "PING", "hello", "", "auth "]), json_scalars))
    return json.dumps(message), [("error", "invalid_message")]


binary_frames = st.binary(min_size=0, max_size=40).map(lambda data: (data, [("error", "invalid_message")]))
unsubscribes = st.just((json.dumps({"type": "unsubscribe"}), []))
actions = st.one_of(subscribes(), pings(), auths(), garbage(), binary_frames, unsubscribes)


def describe(message: dict) -> tuple:
    """A server message -> the model's shape for it."""
    kind = message["type"]
    if kind == "snapshot":
        return ("snapshot", frozenset(prices(message)))
    if kind == "error":
        if message["code"] == "unknown_coins":
            return ("error", "unknown_coins", frozenset(message["coins"]))
        return ("error", message["code"])
    if kind == "pong":
        return ("pong", message.get("id"))
    if kind == "authed":
        return ("authed", message["userId"])
    return (kind,)


# ------------------------------------------------------------------ 1. the parser alone


@given(st.one_of(st.text(max_size=200), json_values.map(json.dumps), actions.map(lambda action: action[0])))
@hypothesis_settings(max_examples=3000, deadline=None)
def test_the_parser_answers_any_text_with_a_message_or_a_documented_error(text):
    if isinstance(text, bytes) or text == "VALID":
        return
    try:
        parse_client_message(text, MAX_COINS, THROTTLES)
    except ProtocolError as error:
        assert error.code in DOCUMENTED_ERRORS - {"unknown_coins"}  # unknown coins is the hub's answer, not the parser's
        assert error.message  # always something a developer can read


@given(subscribes())
@hypothesis_settings(max_examples=2000, deadline=None)
def test_the_parser_agrees_with_the_documented_rules(action):
    """The model above, written from the doc, and the parser must decide the same way."""
    text, expected = action
    first = expected[0]
    try:
        parsed = parse_client_message(text, MAX_COINS, THROTTLES)
    except ProtocolError as error:
        assert first == ("error", error.code)
        return
    assert first[0] == "snapshot"
    wanted = frozenset(COINS) if parsed.coins is None else parsed.coins & frozenset(COINS)
    assert wanted == first[1]


@given(pings())
@hypothesis_settings(max_examples=1000, deadline=None)
def test_the_parser_agrees_with_the_documented_rules_for_pings(action):
    text, expected = action
    try:
        parsed = parse_client_message(text, MAX_COINS, THROTTLES)
    except ProtocolError as error:
        assert expected == [("error", error.code)]
        return
    assert expected == [("pong", parsed.id)]


# ------------------------------------------------------------------ 2. one connection, a random conversation


@given(conversation=st.lists(actions, min_size=1, max_size=25), last=st.lists(st.sampled_from(COINS), min_size=1, max_size=4))
@FUZZ
async def test_a_random_conversation_gets_exactly_the_documented_answers_and_the_connection_stays(
    server, fuzzable, person, conversation, last
):
    phone = await Phone.connect(server)
    try:
        await phone.expect("hello")
        for number, (frame, expected) in enumerate(conversation):
            if frame == "VALID":
                frame = json.dumps({"type": "auth", "token": person["token"]})
                expected = [("authed", person["id"])]
            answer = await answer_to(phone, frame, barrier=f"barrier-{number}")
            assert answer == expected, f"message {number}: {frame!r}"
        # After all that, the connection is open and still does its job.
        answer = await answer_to(phone, json.dumps({"type": "subscribe", "coins": last, "throttleMs": 1000}), barrier="end")
        assert answer == [("snapshot", frozenset(last))]
    finally:
        await phone.close()


async def answer_to(phone: Phone, frame, barrier: str) -> list[tuple]:
    """Send one frame, then a ping as a barrier: everything before its pong is the answer."""
    await phone.connection.send(frame)
    await phone.send(type="ping", id=barrier)
    answer = []
    async with asyncio.timeout(5):
        while True:
            message = await phone.recv(timeout=5)
            if message["type"] in ("heartbeat", "quotes"):
                continue  # the market's own traffic, not an answer
            if message == {"type": "pong", "id": barrier}:
                return answer
            answer.append(describe(message))


# ------------------------------------------------------------------ 3. many connections, random churn


@given(plans=st.lists(st.lists(st.one_of(st.just("all"), st.just(None), st.lists(st.sampled_from(COINS + UNKNOWN_IDS), max_size=5)), min_size=1, max_size=6), min_size=2, max_size=12))
@hypothesis_settings(max_examples=max(EXAMPLES // 4, 15), deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow])
async def test_after_random_concurrent_churn_every_phone_gets_exactly_its_own_coins_and_nothing_leaks(
    server, publisher, fuzzable, plans
):
    """
    Each plan is one phone's subscriptions in order ("all", a list, or None =
    unsubscribe). They all run at once; then one batch moves every coin.
    """
    hub = get_quote_hub()
    phones = [await Phone.connect(server) for _ in plans]
    try:
        await asyncio.gather(*(phone.expect("hello") for phone in phones))

        async def follow(phone: Phone, plan: list) -> frozenset:
            final = frozenset()
            for step, coins in enumerate(plan):
                if coins is None:
                    frame = json.dumps({"type": "unsubscribe"})
                    final = frozenset()
                else:
                    frame = json.dumps({"type": "subscribe", "coins": coins, "throttleMs": 50})
                    final = frozenset(COINS) if coins == "all" else frozenset(coins) & frozenset(COINS)
                await answer_to(phone, frame, barrier=f"step-{step}")
            return final

        finals = await asyncio.gather(*(follow(phone, plan) for phone, plan in zip(phones, plans)))

        # New prices every example: the same prices again would be "nothing
        # moved", and rightly send nothing.
        BATCHES.append(1)
        moved = {coin_id: str(1000 * len(BATCHES) + index) for index, coin_id in enumerate(COINS)}
        await publisher.batch(*[quote(coin_id, price) for coin_id, price in moved.items()])
        for phone, final in zip(phones, finals):
            got = await received_quotes(phone, expecting=bool(final))
            assert got == {coin_id: moved[coin_id] for coin_id in final}
    finally:
        for phone in phones:
            await phone.close()

    # Everyone left: no listener may stay behind in any index.
    async with asyncio.timeout(5):
        while hub.listeners:
            await asyncio.sleep(0.01)
    assert (hub._by_coin, hub._all, +hub._per_ip, hub._by_user) == ({}, set(), {}, {})


BATCHES: list = []


async def received_quotes(phone: Phone, expecting: bool) -> dict:
    """The quotes this phone gets for the batch (none at all for an unsubscribed one)."""
    got = {}
    await phone.send(type="ping", id="after-batch")
    deadline = 2 if expecting else 0.3  # a 50 ms pace: the quotes come well within this
    try:
        async with asyncio.timeout(deadline):
            while True:
                message = await phone.recv(timeout=deadline)
                if message["type"] == "quotes":
                    got.update(prices(message))
                    if expecting:
                        return got
    except TimeoutError:
        pass
    return got
