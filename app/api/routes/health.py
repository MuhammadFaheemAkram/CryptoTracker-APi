"""
Operations endpoints, outside /v1 on purpose: load balancers and Docker
health checks call them. (From ConnectHub, via FlagKit.)

    GET /health    LIVENESS: the process answers. Always 200 (the database
                   status is shown, not enforced: restarting the API doesn't
                   fix a database that's down).
    GET /ready     READINESS: should this instance get traffic? 503 when
                   PostgreSQL is unreachable.

Phase 2 adds Redis and the ingester's heartbeat ("are prices still
arriving?") to these answers.
"""

import asyncio
import logging

from fastapi import APIRouter, Response
from sqlalchemy import text

from app.api.deps import DbSession
from app.schemas import HealthResponse, ReadyResponse

router = APIRouter(tags=["Health"])
logger = logging.getLogger(__name__)

CHECK_TIMEOUT_SECONDS = 2  # a readiness probe must answer quickly, even when a dependency hangs


@router.get("/health", response_model=HealthResponse)
async def health_check(db: DbSession):
    try:
        await db.execute(text("SELECT 1"))
        database_status = "ok"
    except Exception:
        database_status = "unavailable"
    return HealthResponse(status="ok", database=database_status)


@router.get("/ready", response_model=ReadyResponse, responses={503: {"model": ReadyResponse}})
async def readiness(db: DbSession, response: Response):
    try:
        await asyncio.wait_for(db.execute(text("SELECT 1")), CHECK_TIMEOUT_SECONDS)
        postgres = "ok"
    except Exception as error:  # noqa: BLE001 - any failure means "not available"
        logger.warning("Readiness check failed: %s", type(error).__name__)
        postgres = "unavailable"
    if postgres != "ok":
        response.status_code = 503
        return ReadyResponse(status="not_ready", postgres=postgres)
    return ReadyResponse(status="ready", postgres=postgres)
