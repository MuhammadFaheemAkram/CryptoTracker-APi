"""
ONE PHONE'S CONNECTION to GET /v1/ws (Phase 4).

Two tasks per connection, and only ONE of them ever sends:

    receiver: reads what the phone sends (subscribe, unsubscribe, ping, auth),
              answers by PUTTING messages in the listener's outbox
    sender:   the only writer. Sends, in this order:
                1. the outbox (hello, snapshot, pong, error): at once
                2. the coins that moved: at most once per throttleMs
                3. a heartbeat when nothing was sent for heartbeatMs
              and, when the connection must end, "closing" + the close frame

WHY ONE WRITER
If the receiver sent the snapshot itself while the sender was sending an
older update, the older update could arrive AFTER the snapshot and undo it
on the phone. With one writer, messages leave in the order they were made.
(Android analogy: one coroutine owns the socket; others hand it messages
through a Channel.)

BACKPRESSURE: A SLOW PHONE NEVER SLOWS ANYONE ELSE
Each phone has its own sender task. When a phone stops reading (a tunnel,
a frozen app), its send waits for the socket to become writable (uvicorn
waits once 64 KiB are buffered, after the kernel's buffers are full). Only
THAT task waits; the hub keeps telling it "bitcoin changed", which costs a
set entry, not a queue. If one send can't finish within
stream_send_timeout_seconds, the phone is closed with `slow_consumer`
(4008). uvicorn's send writes a frame only once the socket is writable, so
giving up never leaves half a frame on the wire.

SIGNING IN (Phase 7B)
`auth {token}` checks the token like REST does (signature, expiry, and the
account in the database: a disabled account can't sign in), then the hub
files this connection under the person, so their alerts reach it. The
sender ends it at the token's expiry with `auth_expired`: a stolen token
can't keep a socket listening to someone's alerts forever.
"""

import asyncio
import logging
import random
import time
from datetime import UTC, datetime

from fastapi import WebSocket, WebSocketDisconnect
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core import clock
from app.core.config import settings
from app.core.metrics import STREAM_CLOSED, STREAM_SEND
from app.core.security import InvalidTokenError, decode_access_token_with_expiry
from app.repositories import UserRepository
from app.schemas.common import utc_z_text
from app.stream.hub import Listener, QuoteHub, reconnect_delay_ms
from app.stream.protocol import (
    CLOSE_CODES,
    MARKET_UNAVAILABLE,
    MAX_AGE,
    MESSAGE_TOO_BIG,
    SERVER_FULL,
    SERVER_RESTART,
    SLOW_CONSUMER,
    TOO_MANY_CONNECTIONS,
    TOO_MANY_MESSAGES,
    UNKNOWN_COINS,
    INVALID_MESSAGE,
    INVALID_TOKEN,
    Auth,
    Ping,
    ProtocolError,
    Subscribe,
    Unsubscribe,
    auth_expired_message,
    authed_message,
    closing_message,
    error_message,
    heartbeat_message,
    hello_message,
    parse_client_message,
    pong_message,
    quotes_message,
)

logger = logging.getLogger(__name__)

# The phone left on its own (not a reason we close for).
CLIENT_CLOSED = "client_closed"
# How long to try the goodbye ("closing" + close frame) before just dropping.
GOODBYE_TIMEOUT_SECONDS = 1.0
# How long a new connection waits for this process to have the market.
MARKET_WAIT_SECONDS = 2.0


class ClientGone(Exception):
    """The phone's side is gone: nothing more can be sent."""


def client_ip(websocket: WebSocket) -> str:
    # uvicorn fills scope["client"] from the socket, or from X-Forwarded-For
    # when run with --proxy-headers behind a trusted proxy (Phase 8's nginx).
    if websocket.client is None:
        return "unknown"
    return websocket.client.host


class StreamSession:
    def __init__(self, websocket: WebSocket, hub: QuoteHub, listener: Listener, sessions: async_sessionmaker | None = None):
        self.websocket = websocket
        self.hub = hub
        self.listener = listener
        self.sessions = sessions  # Phase 7B: the database, for `auth` only
        self.opened_at = time.monotonic()
        self.sent_messages = 0
        self.sent_quotes = 0
        self.received_messages = 0

    # ------------------------------------------------------------------ sending

    async def send(self, text: str) -> None:
        """One message, or ClientGone. A send stuck for too long = a slow consumer."""
        try:
            started = time.perf_counter()
            async with asyncio.timeout(settings.stream_send_timeout_seconds):
                await self.websocket.send_text(text)
            STREAM_SEND.observe(time.perf_counter() - started)
        except TimeoutError:
            self.listener.close(SLOW_CONSUMER, reconnect_delay_ms())
            raise ClientGone() from None
        except (WebSocketDisconnect, RuntimeError):
            raise ClientGone() from None
        self.sent_messages = self.sent_messages + 1

    async def goodbye(self) -> None:
        """"closing" (why, and when to come back) then the close frame. Best effort: the phone may be gone."""
        reason = self.listener.closed_reason
        if reason not in CLOSE_CODES:
            return  # the phone left by itself: nobody to say goodbye to
        try:
            async with asyncio.timeout(GOODBYE_TIMEOUT_SECONDS):
                await self.websocket.send_text(closing_message(reason, self.listener.retry_ms))
                await self.websocket.close(CLOSE_CODES[reason], reason)
        except (TimeoutError, WebSocketDisconnect, RuntimeError):
            pass

    def changed_quotes(self) -> list[str]:
        """The coins that moved since the last send, as ready-made fragments (cleared)."""
        coins = self.listener.changed_coins
        self.listener.changed_coins = set()
        watching = self.listener.coins
        now = clock.utc_now()
        fragments = []
        for coin_id in sorted(coins):
            if watching is not None and coin_id not in watching:
                continue  # marked before the phone changed its subscription
            if coin_id in self.hub.entries:
                fragments.append(self.hub.fragment(coin_id, now))
        return fragments

    async def send_loop(self) -> None:
        listener = self.listener
        loop = asyncio.get_running_loop()
        last_sent = loop.time()
        last_quotes = float("-inf")
        # Each connection gets its own lifetime (90-100 % of the max), so
        # phones that connected together don't all reconnect together.
        closes_at = loop.time() + settings.stream_max_seconds * random.uniform(0.9, 1.0)
        heartbeat = settings.stream_heartbeat_seconds
        try:
            while True:
                # Clear FIRST, then look: anything that happens after this
                # line sets it again, so no wake-up can be lost.
                listener.wake.clear()
                if listener.closed_reason is not None:
                    await self.goodbye()
                    return

                # 1. The outbox: answers to the phone, never throttled.
                if listener.outbox:
                    while listener.outbox:
                        text = listener.outbox.popleft()
                        await self.send(text)
                        if text.startswith('{"type":"snapshot"'):
                            last_quotes = loop.time()  # the snapshot counts as this period's send
                    last_sent = loop.time()
                    continue

                now = loop.time()
                timeout = min(last_sent + heartbeat, closes_at) - now
                # 2. What moved, at the phone's pace.
                if listener.subscribed and listener.changed_coins:
                    due = last_quotes + listener.throttle_ms / 1000
                    if now >= due:
                        fragments = self.changed_quotes()
                        if fragments:
                            await self.send(quotes_message("quotes", self.hub.seq, fragments))
                            self.sent_quotes = self.sent_quotes + len(fragments)
                            last_quotes = loop.time()
                            last_sent = last_quotes
                        continue
                    timeout = min(timeout, due - now)

                # Phase 7B: the token this connection signed in with expired.
                if listener.auth_deadline is not None:
                    if now >= listener.auth_deadline:
                        self.hub.sign_out(listener)
                        listener.push(auth_expired_message())
                        continue
                    timeout = min(timeout, listener.auth_deadline - now)

                # 3. A heartbeat when quiet; the end of the connection's life.
                if now >= closes_at:
                    listener.close(MAX_AGE, random.randint(0, 1000))
                    continue
                if now >= last_sent + heartbeat:
                    await self.send(heartbeat_message(self.hub.seq, utc_z_text(clock.utc_now())))
                    last_sent = loop.time()
                    continue

                try:
                    async with asyncio.timeout(max(timeout, 0)):
                        await listener.wake.wait()
                except TimeoutError:
                    pass
        except ClientGone:
            if listener.closed_reason == SLOW_CONSUMER:
                await self.goodbye()

    # ------------------------------------------------------------------ receiving

    async def receive_loop(self) -> None:
        """Until the phone leaves (returns) or breaks a rule (closes the listener and returns)."""
        listener = self.listener
        tokens = float(settings.stream_messages_burst)
        refilled_at = time.monotonic()
        while True:
            try:
                message = await self.websocket.receive()
            except (WebSocketDisconnect, RuntimeError):
                listener.close(CLIENT_CLOSED)
                return
            if message["type"] == "websocket.disconnect":
                listener.close(CLIENT_CLOSED)
                return
            self.received_messages = self.received_messages + 1

            # A token bucket: a burst of 20, then 1 a second (a phone sends a
            # subscribe when its screen changes and a ping now and then).
            now = time.monotonic()
            tokens = min(float(settings.stream_messages_burst), tokens + (now - refilled_at) * settings.stream_messages_per_second)
            refilled_at = now
            if tokens < 1:
                listener.close(TOO_MANY_MESSAGES)
                return
            tokens = tokens - 1

            text = message.get("text")
            if text is None:
                listener.push(error_message(INVALID_MESSAGE, "Send text frames with JSON, not binary."))
                continue
            if len(text.encode("utf-8")) > settings.stream_max_message_bytes:
                listener.close(MESSAGE_TOO_BIG)
                return
            try:
                request = parse_client_message(text, settings.stream_max_coins, settings.stream_throttle_options_ms)
            except ProtocolError as error:
                listener.push(error_message(error.code, error.message))
                continue

            if isinstance(request, Subscribe):
                seq, fragments, unknown = self.hub.subscribe(listener, request.coins, request.throttle_ms)
                listener.push(quotes_message("snapshot", seq, fragments))
                if unknown:
                    listener.push(error_message(UNKNOWN_COINS, "These coins aren't in the market; the others are subscribed.", unknown))
            elif isinstance(request, Unsubscribe):
                self.hub.unsubscribe(listener)
            elif isinstance(request, Ping):
                listener.push(pong_message(request.id))
            elif isinstance(request, Auth):
                await self.authenticate(request.token)

    async def authenticate(self, token: str | None) -> None:
        """`auth`: sign this connection in (or out, with no token). Answers authed or invalid_token."""
        listener = self.listener
        if token is None:
            self.hub.sign_out(listener)
            listener.push(authed_message(None, None))
            return
        try:
            user_id, expires_epoch = decode_access_token_with_expiry(token)  # microseconds: fine on the loop
        except InvalidTokenError:
            self.hub.sign_out(listener)
            listener.push(error_message(INVALID_TOKEN, "This token isn't valid (expired?). Refresh it and send auth again."))
            return
        user = None
        if self.sessions is not None:
            # A short session of its own: a socket lives an hour, a connection
            # from the pool must not.
            async with self.sessions() as db:
                user = await UserRepository(db).get_by_id(user_id)
        if user is None or not user.is_active:
            self.hub.sign_out(listener)
            listener.push(error_message(INVALID_TOKEN, "This account can't sign in."))
            return
        loop = asyncio.get_running_loop()
        # The token's expiry in the loop's own clock (time.time() is what
        # PyJWT checked against; the loop's clock never jumps).
        deadline = loop.time() + max(expires_epoch - time.time(), 0)
        self.hub.sign_in(listener, user_id, deadline)
        expires_at = utc_z_text(datetime.fromtimestamp(expires_epoch, tz=UTC))
        listener.push(authed_message(str(user_id), expires_at))


async def refuse(websocket: WebSocket, reason: str, retry_ms: int | None) -> None:
    """Accepted only to say why not: "closing" + the close frame."""
    try:
        async with asyncio.timeout(GOODBYE_TIMEOUT_SECONDS):
            await websocket.send_text(closing_message(reason, retry_ms))
            await websocket.close(CLOSE_CODES[reason], reason)
    except (TimeoutError, WebSocketDisconnect, RuntimeError):
        pass


async def run_stream(websocket: WebSocket, hub: QuoteHub, sessions: async_sessionmaker | None = None) -> None:
    ip = client_ip(websocket)
    await websocket.accept()
    if hub.draining:
        await refuse(websocket, SERVER_RESTART, reconnect_delay_ms())
        return
    if not await hub.wait_loaded(MARKET_WAIT_SECONDS):
        await refuse(websocket, MARKET_UNAVAILABLE, reconnect_delay_ms())
        return
    # The limits are checked and the phone added with NO await in between.
    if hub.count >= settings.stream_max_connections:
        await refuse(websocket, SERVER_FULL, reconnect_delay_ms())
        return
    if hub.count_for_ip(ip) >= settings.stream_max_connections_per_ip:
        await refuse(websocket, TOO_MANY_CONNECTIONS, None)
        return
    listener = Listener(ip)
    hub.add(listener)
    session = StreamSession(websocket, hub, listener, sessions)
    listener.push(
        hello_message(
            utc_z_text(clock.utc_now()),
            int(settings.stream_heartbeat_seconds * 1000),
            settings.stream_throttle_options_ms,
            settings.stream_max_coins,
        )
    )
    receiver = asyncio.create_task(session.receive_loop())
    sender = asyncio.create_task(session.send_loop())
    try:
        # The sender ends the connection (it is the only one that may send
        # the goodbye); the receiver only reports why. Wait for the sender,
        # except when the phone simply left: then nothing is left to send.
        await asyncio.wait({receiver, sender}, return_when=asyncio.FIRST_COMPLETED)
        if listener.closed_reason == CLIENT_CLOSED:
            sender.cancel()
        else:
            await sender
    finally:
        for task in (receiver, sender):
            task.cancel()
        await asyncio.gather(receiver, sender, return_exceptions=True)
        hub.remove(listener)
        STREAM_CLOSED.labels(listener.closed_reason or "unknown").inc()
        logger.info(
            "Stream closed (%s) after %.1f s: %s messages out (%s quotes), %s in; %s",
            listener.closed_reason, time.monotonic() - session.opened_at,
            session.sent_messages, session.sent_quotes, session.received_messages, ip,
        )
