"""
Your own account (under /v1, login required):

    GET    /me                            who am I?
    PATCH  /me                            change your display name
    GET    /me/devices                    the installations you're logged in on (Phase 7B)
    PUT    /me/devices/{installationId}   register / update this installation + its push token
    DELETE /me/devices/{installationId}   stop alerts to it (logout does this too)

From Phase 6 your watchlist, portfolio and settings live under /me too, so
one rule makes all of it private (app/core/middleware.py).
"""

import uuid

from fastapi import APIRouter, status

from app.api.deps import CurrentUser, DeviceServiceDep, MeServiceDep
from app.schemas import MeResponse, MeUpdate
from app.schemas.devices import DeviceRegister, DeviceResponse

router = APIRouter(prefix="/me", tags=["Me"])


@router.get("", response_model=MeResponse)
async def read_me(user: CurrentUser):
    return user


@router.patch("", response_model=MeResponse)
async def update_me(body: MeUpdate, service: MeServiceDep):
    """`{"name": "Sara Ahmed"}`."""
    return await service.update(body)


@router.get("/devices", response_model=list[DeviceResponse])
async def list_devices(service: DeviceServiceDep):
    """Where you're logged in, most recently seen first."""
    return await service.list()


@router.put("/devices/{installation_id}", response_model=DeviceResponse)
async def register_device(installation_id: uuid.UUID, body: DeviceRegister, service: DeviceServiceDep):
    """
    Call after login, whenever FCM gives the app a new token, and on app start
    (at most daily). Idempotent: the same call twice leaves one row. A token
    already registered by ANOTHER installation moves here.
    """
    return await service.register(installation_id, body)


@router.delete("/devices/{installation_id}", status_code=status.HTTP_204_NO_CONTENT)
async def remove_device(installation_id: uuid.UUID, service: DeviceServiceDep):
    """Stop price alerts to that installation. Always 204 (also for ids that aren't yours)."""
    await service.remove(installation_id)
