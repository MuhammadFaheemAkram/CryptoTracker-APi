"""Shapes of GET /health and GET /ready. (Redis joins them in Phase 2.)"""

from pydantic import BaseModel


class HealthResponse(BaseModel):
    status: str
    database: str


class ReadyResponse(BaseModel):
    status: str
    postgres: str
