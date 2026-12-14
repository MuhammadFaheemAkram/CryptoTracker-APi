"""
Shapes of GET /health and GET /ready.

Phase 2 adds Redis and the market:
    redis    "ok" / "unavailable"
    market   "live"     the ingester's leader wrote within MARKET_LIVE_SECONDS
             "stale"    it wrote, but longer ago (no leader right now?)
             "unknown"  no heartbeat at all (never started, or Redis is down)
"""

from pydantic import BaseModel


class HealthResponse(BaseModel):
    status: str
    database: str
    redis: str


class ReadyResponse(BaseModel):
    status: str
    postgres: str
    redis: str | None = None
    market: str | None = None
