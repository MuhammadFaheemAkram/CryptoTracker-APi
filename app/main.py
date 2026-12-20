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

import asyncio
import logging
import signal
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.router import api_router
from app.api.routes import health
from app.core.config import settings
from app.core.database import engine
from app.core.exceptions import register_exception_handlers
from app.core.gc_tuning import tune_gc
from app.core.logging import setup_logging
from app.core.middleware import RequestContextMiddleware
from app.core.tracing import instrument_app, setup_tracing, shutdown_tracing
from app.core.redis_client import close_redis
from app.stream.hub import close_quote_hub, get_quote_hub
from app.stream.protocol import SERVER_RESTART

# Configure logging FIRST, so everything below can log.
setup_logging(settings.log_level, settings.log_json)
logger = logging.getLogger(__name__)


def drain_streams_on_exit(
    signals=(signal.SIGTERM, signal.SIGINT),
    drain: Callable[[], None] | None = None,
    drained: Callable[[float], Awaitable[None]] | None = None,
) -> None:
    """
    GRACEFUL SHUTDOWN WITH WEBSOCKETS (Phase 4).

    On SIGTERM (a deploy, `docker stop`), uvicorn's shutdown CLOSES every
    WebSocket itself (code 1012), within about 0.1 s, with no word about
    when to come back: every phone would reconnect in the same second.

    So our handler goes IN FRONT of uvicorn's:
      1. every phone is told "closing, reconnect in N ms" (N random in
         1-10 s, its own per phone) and its connection is closed by us;
      2. only when that's done (or after stream_drain_seconds at most) is
         uvicorn's own handler called, and uvicorn shuts down as usual.
    The phones come back spread over ~9 s, to the other API processes.

    Found in the measurement (docs/PHASE_4_SUMMARY.md): calling uvicorn's
    handler right after starting the drain (FlagKit's order, fine for its SSE
    streams, which uvicorn doesn't close actively) let uvicorn cut most of
    2,000 phones before their "closing" was sent: all back within 1.2 s.

    A SECOND signal (Ctrl-C twice) goes to uvicorn at once: no waiting.

    loop.call_soon_threadsafe: a signal handler runs between two bytecodes of
    whatever was running, so it must not touch asyncio objects itself; it
    asks the event loop to do it next.
    """
    loop = asyncio.get_running_loop()
    if drain is None:
        def drain() -> None:
            get_quote_hub().drain(SERVER_RESTART)
    if drained is None:
        async def drained(seconds: float) -> None:
            await get_quote_hub().wait_empty(seconds)
    draining: list[asyncio.Task] = []

    async def finish(signum, frame, previous) -> None:
        await drained(settings.stream_drain_seconds)
        previous(signum, frame)

    def start(signum, frame, previous) -> None:
        if draining:
            previous(signum, frame)  # the second signal: stop now
            return
        drain()
        draining.append(loop.create_task(finish(signum, frame, previous)))

    for sig in signals:
        try:
            previous = signal.getsignal(sig)
        except ValueError:
            return  # not the main thread (some test runners): nothing to chain
        if not callable(previous):
            continue  # SIG_DFL / SIG_IGN: not running under uvicorn's handler

        def handler(signum, frame, previous=previous):
            loop.call_soon_threadsafe(start, signum, frame, previous)

        try:
            signal.signal(sig, handler)
        except ValueError:
            return


# Phase 8: OpenTelemetry, when OTEL_ENABLED (app/core/tracing.py).
setup_tracing("cryptotracker-api", [engine.sync_engine])


@asynccontextmanager
async def lifespan(api: FastAPI) -> AsyncIterator[None]:
    """Startup before `yield`, shutdown after it."""
    drain_streams_on_exit()
    get_quote_hub().ensure_started()  # subscribe now, not at the first phone
    tune_gc("api")  # Phase 8B: last, so everything made at startup is frozen
    yield  # the app serves requests while we're paused here
    await close_quote_hub()
    await close_redis()
    await engine.dispose()
    shutdown_tracing()  # Phase 8: send the last spans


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

# Phase 8: a SERVER span per request (a no-op when tracing is off). Added last,
# so it wraps everything above, the request-id middleware included.
instrument_app(app)

# EC2, behind https://<domain>/<app>/: Swagger's Authorize posts to the login
# URL under that prefix, not the site's root (app/core/openapi_paths.py).
from app.core.openapi_paths import serve_openapi_with_prefix  # noqa: E402

serve_openapi_with_prefix(app)
