"""
Operations endpoints, outside /v1 on purpose: load balancers and Docker
health checks call them. (From ConnectHub, via FlagKit.)

    GET /health    LIVENESS: the process answers. Always 200 (the database
                   and Redis are shown, not enforced: restarting the API
                   doesn't fix a database that's down).
    GET /ready     READINESS: should this instance get traffic? 503 ONLY
                   when PostgreSQL is unreachable.

Phase 2 adds Redis and the MARKET to /ready, but neither can make it 503:
  - Redis down: the API serves prices from PostgreSQL (a few seconds older).
  - No ingester leading ("stale"): the API still serves the last prices,
    each with its updatedAt. Taking every API instance out of the load
    balancer would turn "prices paused" into "the app is down".
They're there for people and dashboards: "market": "stale" is the first
thing to look at when phones say prices stopped moving.
"""

import asyncio
import logging

from fastapi import APIRouter, Response
from sqlalchemy import text

from app.api.deps import DbSession
from app.core import clock
from app.core.config import settings
from app.core.metrics import render
from app.core.redis_client import get_redis
from app.market.snapshot import read_heartbeat
from app.schemas import HealthResponse, ReadyResponse

router = APIRouter(tags=["Health"])
logger = logging.getLogger(__name__)

CHECK_TIMEOUT_SECONDS = 2  # a readiness probe must answer quickly, even when a dependency hangs


async def redis_and_market() -> tuple[str, str]:
    """("ok" | "unavailable", "live" | "stale" | "unknown") in one Redis GET."""
    try:
        heartbeat = await read_heartbeat(get_redis())
    except Exception:  # noqa: BLE001 - any failure means "not available"
        return "unavailable", "unknown"
    if heartbeat is None:
        return "ok", "unknown"
    age = (clock.utc_now() - heartbeat).total_seconds()
    if age <= settings.market_live_seconds:
        return "ok", "live"
    return "ok", "stale"


@router.get("/health", response_model=HealthResponse)
async def health_check(db: DbSession):
    try:
        await db.execute(text("SELECT 1"))
        database_status = "ok"
    except Exception:
        database_status = "unavailable"
    redis_status, _ = await redis_and_market()
    return HealthResponse(status="ok", database=database_status, redis=redis_status)


@router.get("/ready", response_model=ReadyResponse, responses={503: {"model": ReadyResponse}})
async def readiness(db: DbSession, response: Response):
    try:
        await asyncio.wait_for(db.execute(text("SELECT 1")), CHECK_TIMEOUT_SECONDS)
        postgres = "ok"
    except Exception as error:  # noqa: BLE001 - any failure means "not available"
        logger.warning("Readiness check failed: %s", type(error).__name__)
        postgres = "unavailable"
    redis_status, market = await redis_and_market()
    if postgres != "ok":
        response.status_code = 503
        return ReadyResponse(status="not_ready", postgres=postgres, redis=redis_status, market=market)
    return ReadyResponse(status="ready", postgres=postgres, redis=redis_status, market=market)


@router.get("/metrics", include_in_schema=False)
async def metrics() -> Response:
    """
    Phase 8: this replica's metrics for Prometheus (app/core/metrics.py).
    Not reachable through nginx: Prometheus scrapes each replica directly
    on the internal network, so the numbers never mix two replicas.
    """
    body, content_type = render()
    return Response(content=body, media_type=content_type)
