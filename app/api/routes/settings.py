"""
Your settings (Phase 6A, login required: under /v1/me).

    GET   /me/settings     {"currency": "USD", "appearance": "SYSTEM", "updatedAt": null}
    PATCH /me/settings     {"currency": "EUR"}   only what changed

The tick interval is NOT here: it describes the device, not the person
(app/models/account_data.py).
"""

from fastapi import APIRouter

from app.api.deps import SettingsServiceDep
from app.schemas import SettingsResponse, SettingsUpdate

router = APIRouter(prefix="/me/settings", tags=["Settings"])


@router.get("", response_model=SettingsResponse)
async def read_settings(service: SettingsServiceDep):
    """The defaults (`updatedAt` null) until you change something."""
    return await service.read()


@router.patch("", response_model=SettingsResponse)
async def update_settings(body: SettingsUpdate, service: SettingsServiceDep):
    """Send only the fields that changed; the others keep their values on every phone."""
    return await service.update(body.model_dump(exclude_unset=True))
