"""
GET /v1/ws: the live market as a WebSocket (Phase 4). The protocol is in
docs/STREAM_PROTOCOL.md; the work is in app/stream/.

Public, like the rest of the market: no login, so the app shows live prices
on first launch. (Phase 7 adds an optional "auth" message for alerts.)

Why a WebSocket and not SSE (FlagKit, Evently)? The phone TALKS here too:
it says which coins are on its screen and how often it wants them, and
changes that as the user scrolls or changes the setting. SSE only goes one
way. Both apps' HTTP clients speak WebSocket already (OkHttp,
URLSessionWebSocketTask).
"""

from fastapi import APIRouter, WebSocket

from app.stream.hub import get_quote_hub
from app.stream.session import run_stream

router = APIRouter(tags=["stream"])


@router.websocket("/ws")
async def market_stream(websocket: WebSocket) -> None:
    await run_stream(websocket, get_quote_hub())
