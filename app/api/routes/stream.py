"""
GET /v1/ws: the live market as a WebSocket (Phase 4). The protocol is in
docs/STREAM_PROTOCOL.md; the work is in app/stream/.

Public, like the rest of the market: no login, so the app shows live prices
on first launch. Phase 7B adds an optional "auth" message: a signed-in
phone also gets its price alerts the moment they fire.

Why a WebSocket and not SSE (FlagKit, Evently)? The phone TALKS here too:
it says which coins are on its screen and how often it wants them, and
changes that as the user scrolls or changes the setting. SSE only goes one
way. Both apps' HTTP clients speak WebSocket already (OkHttp,
URLSessionWebSocketTask).
"""

from typing import Annotated

from fastapi import APIRouter, Depends, WebSocket
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.database import get_session_factory
from app.stream.hub import get_quote_hub
from app.stream.session import run_stream

router = APIRouter(tags=["stream"])


@router.websocket("/ws")
async def market_stream(websocket: WebSocket, sessions: Annotated[async_sessionmaker, Depends(get_session_factory)]) -> None:
    await run_stream(websocket, get_quote_hub(), sessions)
