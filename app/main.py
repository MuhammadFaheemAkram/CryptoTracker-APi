"""
Application entry point.

Run (project root, virtual env active):
    fastapi dev app/main.py --port 8016

Docs:  http://127.0.0.1:8016/docs
(8000 Movie, 8001 SpendWise, 8002 Evently, 8004 Momentum, 8006 ConnectHub,
8008 DevJourney, 8010 RoamReady, 8012 TrackLite, 8014 FlagKit.)

ONE PROCESS, ONE EVENT LOOP (as in every async project so far): every
`async def` endpoint runs on it, taking turns at each `await`.

THIS IS THE `api` PROCESS. From Phase 2 there are three kinds of process
(docs/ROADMAP.md): `api` (this one, many copies), `ingester` (exactly one
active: it owns the live market) and `worker` (background jobs). The api
never talks to an exchange itself: it reads the leader's snapshot from Redis
(app/services/market_view.py).
"""

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.router import api_router
from app.api.routes import health
from app.core.config import settings
from app.core.database import engine
from app.core.exceptions import register_exception_handlers
from app.core.logging import setup_logging
from app.core.middleware import RequestContextMiddleware
from app.core.redis_client import close_redis

# Configure logging FIRST, so everything below can log.
setup_logging(settings.log_level, settings.log_json)
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(api: FastAPI) -> AsyncIterator[None]:
    """Startup before `yield`, shutdown after it."""
    yield  # the app serves requests while we're paused here
    await close_redis()
    await engine.dispose()


app = FastAPI(
    lifespan=lifespan,
    title=settings.app_name,
    version=settings.app_version,
    description=(
        "Async FastAPI + PostgreSQL backend for CryptoTracker (Android and iOS): a live crypto market, "
        "watchlist, portfolio and price alerts. Everything is under `/v1`. The **market** "
        "(`/v1/market/...`) is public and cacheable; **your data** (`/v1/me...`) needs a login. "
        "Money is sent as exact decimal **text** (`\"67240.5\"`), never as a JSON number."
    ),
)

register_exception_handlers(app)
app.add_middleware(RequestContextMiddleware)
app.include_router(health.router)
app.include_router(api_router, prefix=settings.api_v1_prefix)
