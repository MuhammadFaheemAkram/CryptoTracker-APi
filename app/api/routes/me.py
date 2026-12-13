"""
Your own account (under /v1, login required):

    GET    /me     who am I?
    PATCH  /me     change your display name

From Phase 6 your watchlist, portfolio and settings live under /me too, so
one rule makes all of it private (app/core/middleware.py).
"""

from fastapi import APIRouter

from app.api.deps import CurrentUser, MeServiceDep
from app.schemas import MeResponse, MeUpdate

router = APIRouter(prefix="/me", tags=["Me"])


@router.get("", response_model=MeResponse)
async def read_me(user: CurrentUser):
    return user


@router.patch("", response_model=MeResponse)
async def update_me(body: MeUpdate, service: MeServiceDep):
    """`{"name": "Sara Ahmed"}`."""
    return await service.update(body)
