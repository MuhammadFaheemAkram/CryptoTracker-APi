"""
THE STREAM PROTOCOL, v1 (Phase 4): what goes over GET /v1/ws, as code.
The prose version for the app phases is docs/STREAM_PROTOCOL.md.

Every message is ONE JSON object in ONE text frame, with a "type".

    phone -> server                          server -> phone
    ---------------                          ---------------
    subscribe {coins, throttleMs}            hello {protocol, heartbeatMs, throttleOptionsMs, ...}
    unsubscribe                              snapshot {seq, quotes}   (after every subscribe)
    ping {id?}                               quotes {seq, quotes}     (what moved, at the phone's pace)
    auth {token | null}      (Phase 7B)      heartbeat {seq, serverTime}
                                             pong {id?}
                                             error {code, message}    (the connection stays open)
                                             closing {reason, retryMs} (then the server closes)
                                             authed {userId, expiresAt}   (Phase 7B: the answer to auth)
                                             alert {notification}         (Phase 7B: one of your alerts fired)
                                             auth_expired                 (Phase 7B: send a fresh token)

SIGNING IN IS OPTIONAL AND PER CONNECTION (Phase 7B)
The market stays public: a phone that never sends `auth` gets exactly the
v1 stream. A signed-in phone ALSO gets its alerts the moment they fire.
The same access token as REST; the socket stays signed in until that token
expires (then `auth_expired`: refresh it and send `auth` again). `auth`
with a null token signs this connection out (the app logged out).

This module is PURE: it parses what a phone sent and builds what the server
sends, and knows nothing about sockets, Redis or time. That makes every
rule here testable with one line (tests/test_stream_protocol.py), the way
Android keeps a DTO mapper free of Retrofit.

WHY "subscribe" REPLACES instead of adding
A phone sends the coins on its screen. When the list scrolls, it sends the
new list: one message, no "add 3, remove 2" bookkeeping that can drift out
of sync after a lost message. Each subscribe answers with a full snapshot of
exactly those coins, so the phone's state is right after every subscribe.
"""

import json
import re
from dataclasses import dataclass

PROTOCOL_VERSION = 1

# --- Why a connection ended: the `reason` of "closing" + the close code ------------
# Close codes 1000-2999 are the WebSocket standard's (RFC 6455), 4000-4999 are
# the application's own. A phone decides what to do from the CODE alone; the
# closing message adds the reason and how long to wait.
SERVER_RESTART = "server_restart"  # 1012: a deploy; reconnect after retryMs (to another process)
SERVER_FULL = "server_full"  # 1013: this process has too many sockets; retry after retryMs
MARKET_UNAVAILABLE = "market_unavailable"  # 1013: this process never got the market from Redis
MAX_AGE = "max_age"  # 4000: lived its hour; reconnect after retryMs (short)
SLOW_CONSUMER = "slow_consumer"  # 4008: the phone stopped reading; reconnect when it can
TOO_MANY_CONNECTIONS = "too_many_connections"  # 1008: too many sockets from one IP
TOO_MANY_MESSAGES = "too_many_messages"  # 1008: the phone sent faster than allowed
MESSAGE_TOO_BIG = "message_too_big"  # 1009

CLOSE_CODES = {
    SERVER_RESTART: 1012,
    SERVER_FULL: 1013,
    MARKET_UNAVAILABLE: 1013,
    MAX_AGE: 4000,
    SLOW_CONSUMER: 4008,
    TOO_MANY_CONNECTIONS: 1008,
    TOO_MANY_MESSAGES: 1008,
    MESSAGE_TOO_BIG: 1009,
}

# --- Error codes: a message the server can't use; the connection stays open ---------
INVALID_MESSAGE = "invalid_message"  # not JSON, not an object, no known "type"
INVALID_COINS = "invalid_coins"  # "coins" is not "all" or a list of coin ids
INVALID_THROTTLE = "invalid_throttle"  # throttleMs is not one of throttleOptionsMs
TOO_MANY_COINS = "too_many_coins"
UNKNOWN_COINS = "unknown_coins"  # some ids aren't in the market: the rest are subscribed
INVALID_TOKEN = "invalid_token"  # Phase 7B: auth with a bad, expired or disabled account's token

COIN_ID = re.compile(r"^[a-z0-9]+(-[a-z0-9]+)*$")  # the same rule as coins.id (app/models/coin.py)
ALL = "all"


class ProtocolError(Exception):
    """A phone's message that can't be used. Answered with an `error`, the connection stays."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass(frozen=True)
class Subscribe:
    coins: frozenset[str] | None  # None = "all": every coin the market follows, new ones included
    throttle_ms: int


@dataclass(frozen=True)
class Unsubscribe:
    pass


@dataclass(frozen=True)
class Ping:
    id: str | int | None


@dataclass(frozen=True)
class Auth:
    token: str | None  # None = sign this connection out


# A JWT is a few hundred characters; the message limit (4 KB) bounds it anyway.
MAX_TOKEN_LENGTH = 2048


def parse_client_message(text: str, max_coins: int, throttle_options_ms: list[int]) -> Subscribe | Unsubscribe | Ping | Auth:
    """A phone's text frame -> one of the four messages, or ProtocolError."""
    try:
        message = json.loads(text)
    except ValueError:
        raise ProtocolError(INVALID_MESSAGE, "Not JSON.") from None
    if not isinstance(message, dict):
        raise ProtocolError(INVALID_MESSAGE, "A message is a JSON object with a \"type\".")
    kind = message.get("type")

    if kind == "subscribe":
        throttle = message.get("throttleMs")
        # bool is an int in Python (True == 1): refuse it explicitly.
        if isinstance(throttle, bool) or not isinstance(throttle, int) or throttle not in throttle_options_ms:
            raise ProtocolError(INVALID_THROTTLE, f"throttleMs must be one of {throttle_options_ms}.")
        coins = message.get("coins")
        if coins == ALL:
            return Subscribe(None, throttle)
        if not isinstance(coins, list):
            raise ProtocolError(INVALID_COINS, 'coins must be "all" or a list of coin ids.')
        if len(coins) > max_coins:
            raise ProtocolError(TOO_MANY_COINS, f"At most {max_coins} coins per subscribe.")
        wanted = set()
        for coin_id in coins:
            if not isinstance(coin_id, str) or len(coin_id) > 64 or not COIN_ID.match(coin_id):
                raise ProtocolError(INVALID_COINS, "A coin id is lowercase letters, digits and dashes, like \"bitcoin\".")
            wanted.add(coin_id)
        return Subscribe(frozenset(wanted), throttle)

    if kind == "unsubscribe":
        return Unsubscribe()

    if kind == "ping":
        ping_id = message.get("id")
        if ping_id is not None and (isinstance(ping_id, bool) or not isinstance(ping_id, (str, int)) or len(str(ping_id)) > 64):
            raise ProtocolError(INVALID_MESSAGE, "A ping's id is a short string or number.")
        return Ping(ping_id)

    if kind == "auth":
        token = message.get("token")
        if token is not None and (not isinstance(token, str) or len(token) == 0 or len(token) > MAX_TOKEN_LENGTH):
            raise ProtocolError(INVALID_TOKEN, "token is your access token, or null to sign out.")
        return Auth(token)

    raise ProtocolError(INVALID_MESSAGE, 'Unknown "type": expected subscribe, unsubscribe, ping or auth.')


# --- What the server sends ---------------------------------------------------------


def to_text(message: dict) -> str:
    return json.dumps(message, separators=(",", ":"), ensure_ascii=False)


def quote_fragment(entry: dict, stale: bool) -> str:
    """
    One quote as JSON text, the same fields as GET /v1/market/quotes:
    {"coinId","price","change24hPct","source","updatedAt","stale"}.
    Built once per (quote, stale) by the hub and reused for every phone.
    """
    return to_text(
        {
            "coinId": entry["coinId"],
            "price": entry["price"],
            "change24hPct": entry["change24hPct"],
            "source": entry["source"],
            "updatedAt": entry["updatedAt"],
            "stale": stale,
        }
    )


def quotes_message(kind: str, seq: int | None, fragments: list[str]) -> str:
    """"snapshot" or "quotes": joined from ready-made fragments, no JSON encoding per phone."""
    seq_text = "null" if seq is None else str(seq)
    return '{"type":"' + kind + '","seq":' + seq_text + ',"quotes":[' + ",".join(fragments) + "]}"


def hello_message(server_time: str, heartbeat_ms: int, throttle_options_ms: list[int], max_coins: int) -> str:
    return to_text(
        {
            "type": "hello",
            "protocol": PROTOCOL_VERSION,
            "serverTime": server_time,
            "heartbeatMs": heartbeat_ms,
            "throttleOptionsMs": throttle_options_ms,
            "maxCoins": max_coins,
        }
    )


def heartbeat_message(seq: int | None, server_time: str) -> str:
    return to_text({"type": "heartbeat", "seq": seq, "serverTime": server_time})


def pong_message(ping_id: str | int | None) -> str:
    message = {"type": "pong"}
    if ping_id is not None:
        message["id"] = ping_id
    return to_text(message)


def error_message(code: str, message: str, coins: list[str] | None = None) -> str:
    body = {"type": "error", "code": code, "message": message}
    if coins is not None:
        body["coins"] = coins
    return to_text(body)


def closing_message(reason: str, retry_ms: int | None) -> str:
    return to_text({"type": "closing", "reason": reason, "retryMs": retry_ms})


def authed_message(user_id: str | None, expires_at: str | None) -> str:
    """The answer to `auth`: who this connection is now (null: nobody)."""
    return to_text({"type": "authed", "userId": user_id, "expiresAt": expires_at})


def auth_expired_message() -> str:
    return to_text({"type": "auth_expired"})


def alert_message(notification_text: str) -> str:
    """
    One of your alerts fired. `notification_text` is GET /me/notifications'
    JSON for it, made once by the ingester (app/ingester/announcer.py) and
    re-sent as is: the apps decode it with the same DTO.
    """
    return '{"type":"alert","notification":' + notification_text + "}"
