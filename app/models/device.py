"""
The `devices` table (Phase 7B): one row per APP INSTALLATION that is logged
in, and its push token. (From RoamReady, which had it from DevJourney and
ConnectHub.)

    installation_id  a UUID the app makes ONCE, on its first launch, and keeps
                     (Android: DataStore; iOS: UserDefaults): "this copy of the
                     app on this phone"
    user_id          who is logged in there now
    platform         ANDROID | IOS
    push_token       the FCM registration token; NULL until the app has one,
                     or when the person turned notifications off
    app_version, os_version, locale, time_zone
                     what support needs to know (and a later phase's texts)
    last_seen_at     the last time the app checked in (PUT). The worker
                     removes devices not seen for 60 days.

WHY THE INSTALLATION AND NOT THE TOKEN AS THE KEY
An FCM token CHANGES: after a reinstall, a backup restore, or when Firebase
rotates it. The installation id stays for the life of the install, so a new
token is an UPDATE of the same row, not a new "device" every few weeks
(with the old token left behind, still looking valid).

THE FOUR RULES THAT KEEP PUSH SAFE (tests/test_devices.py proves each one)
  1. A person can have MANY devices (phone + tablet): one row each, one push each.
  2. A device belongs to ONE person at a time. Someone else logging in on
     the same phone takes the row over, and the previous person's session
     there ends (app/services/auth_service.py): their price alerts must not
     appear on a phone that isn't theirs any more.
  3. A push token belongs to ONE installation. When a token turns up on a new
     installation (an app restored from a backup), the old row loses it:
     otherwise the phone would get every alert twice.
  4. Logging out deletes the row: no more alerts to that phone.

Android analogy: WorkManager's unique work name. A stable key, so repeated
registrations replace instead of piling up.
"""

import uuid
from datetime import datetime

from sqlalchemy import CheckConstraint, DateTime, ForeignKey, String, Uuid
from sqlalchemy.orm import Mapped, mapped_column

from app.models.account_data import sql_list
from app.models.base import Base

ANDROID = "ANDROID"
IOS = "IOS"
PLATFORMS = (ANDROID, IOS)


class Device(Base):
    __tablename__ = "devices"
    __table_args__ = (CheckConstraint(f"platform IN ({sql_list(PLATFORMS)})", name="platform_known"),)

    installation_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    user_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("users.id", ondelete="CASCADE"), index=True)
    platform: Mapped[str] = mapped_column(String(8))
    # UNIQUE: rule 3, in the database too. PostgreSQL allows many NULLs in a
    # unique column, so devices without a token are fine. FCM tokens are
    # ~160 characters; 512 leaves room.
    push_token: Mapped[str | None] = mapped_column(String(512), unique=True)
    app_version: Mapped[str | None] = mapped_column(String(32))
    os_version: Mapped[str | None] = mapped_column(String(32))
    locale: Mapped[str | None] = mapped_column(String(35))
    time_zone: Mapped[str | None] = mapped_column(String(64))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    # The worker's monthly clean-up reads this (old installations nobody opens).
    last_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)

    def __repr__(self) -> str:
        return f"<Device {self.platform} {self.installation_id}>"
