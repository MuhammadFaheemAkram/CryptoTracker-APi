"""
DeviceService (Phase 7B): the app installations a person is logged in on,
and their push tokens. The rules are in app/models/device.py; this is
RoamReady's service with the repository folded in (four small statements).

    register(installation_id, data)   PUT    /me/devices/{installationId}
    list()                            GET    /me/devices
    remove(installation_id)           DELETE /me/devices/{installationId}

Logout (AuthService) removes the device too. DELETE is for an app that wants
to stop alerts WITHOUT logging out (the person revoked the OS permission).

The module-level functions are shared with AuthService (login, logout) and
the worker (dead tokens, the monthly clean-up).
"""

import uuid
from datetime import datetime, timedelta

from sqlalchemy import delete, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core import clock
from app.models import Device, User
from app.schemas.devices import DeviceRegister, DeviceResponse


def to_response(device: Device) -> DeviceResponse:
    return DeviceResponse(
        installation_id=device.installation_id,
        platform=device.platform,
        has_push_token=device.push_token is not None,
        app_version=device.app_version,
        os_version=device.os_version,
        locale=device.locale,
        time_zone=device.time_zone,
        created_at=device.created_at,
        last_seen_at=device.last_seen_at,
    )


async def delete_device(db: AsyncSession, installation_id: uuid.UUID, user_id: uuid.UUID) -> int:
    """
    One installation's row, only if it belongs to `user_id` (nobody can stop
    someone else's alerts by guessing ids). Doesn't commit.
    """
    statement = delete(Device).where(Device.installation_id == installation_id, Device.user_id == user_id)
    result = await db.execute(statement)
    return result.rowcount


async def delete_if_someone_elses(db: AsyncSession, installation_id: uuid.UUID, user_id: uuid.UUID) -> int:
    """At login (rule 2): the installation's row goes unless it already belongs to the person logging in."""
    statement = delete(Device).where(Device.installation_id == installation_id, Device.user_id != user_id)
    result = await db.execute(statement)
    return result.rowcount


async def forget_dead_tokens(db: AsyncSession, tokens: list[str]) -> int:
    """
    FCM said these tokens are dead (the app was uninstalled): the rows keep
    their installation (the person may still be logged in there; the app
    sends a new token on its next start), but lose the token. Doesn't commit.
    """
    if len(tokens) == 0:
        return 0
    result = await db.execute(update(Device).where(Device.push_token.in_(tokens)).values(push_token=None))
    return result.rowcount


async def remove_stale_devices(db: AsyncSession, now: datetime, days: int) -> int:
    """The worker's daily clean-up: installations not seen for `days` days. Doesn't commit."""
    result = await db.execute(delete(Device).where(Device.last_seen_at < now - timedelta(days=days)))
    return result.rowcount


class DeviceService:
    def __init__(self, db: AsyncSession, user: User):
        self.db = db
        self.user = user

    async def register(self, installation_id: uuid.UUID, data: DeviceRegister) -> DeviceResponse:
        """
        Create or replace the row for this installation, in one transaction:
          1. if ANOTHER installation holds this token, it loses it (rule 3),
             BEFORE we give it to this row (the UNIQUE index would refuse);
          2. INSERT ... ON CONFLICT (installation_id) DO UPDATE: the row is
             (now) mine (rules 1-2), in ONE atomic statement. "Find, then
             insert or update" in Python would race: an app often sends two
             registrations at once (login + a token refresh), and both would
             see "no row" and both INSERT.
        The whole body replaces the row (PUT): a field left out becomes NULL,
        so a token the app no longer has is really gone.
        """
        now = clock.utc_now()
        if data.push_token is not None:
            await self.db.execute(
                update(Device)
                .where(Device.push_token == data.push_token, Device.installation_id != installation_id)
                .values(push_token=None)
            )
        values = {
            "installation_id": installation_id,
            "user_id": self.user.id,
            "platform": data.platform,
            "push_token": data.push_token,
            "app_version": data.app_version,
            "os_version": data.os_version,
            "locale": data.locale,
            "time_zone": data.time_zone,
            "created_at": now,
            "updated_at": now,
            "last_seen_at": now,
        }
        updatable = {}
        for key, value in values.items():
            if key not in ("installation_id", "created_at"):
                updatable[key] = value
        statement = (
            insert(Device)
            .values(**values)
            .on_conflict_do_update(index_elements=[Device.installation_id], set_=updatable)
            .returning(Device)
        )
        # populate_existing: if this session already holds the row, refresh it.
        device = (await self.db.scalars(statement, execution_options={"populate_existing": True})).one()
        response = to_response(device)
        await self.db.commit()
        return response

    async def list(self) -> list[DeviceResponse]:
        statement = select(Device).where(Device.user_id == self.user.id).order_by(Device.last_seen_at.desc())
        responses = []
        for device in await self.db.scalars(statement):
            responses.append(to_response(device))
        return responses

    async def remove(self, installation_id: uuid.UUID) -> None:
        """Always 204. Someone else's installation id is silently ignored (no hint that it exists)."""
        await delete_device(self.db, installation_id, self.user.id)
        await self.db.commit()
