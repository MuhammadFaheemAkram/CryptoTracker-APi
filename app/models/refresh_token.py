"""
The `refresh_tokens` table: one row per refresh token ever issued.
Carried over from FlagKit. Phase 7B adds `installation_id`: WHICH copy of
the app the login was made on (the X-Installation-ID header), so logging out
there also stops that phone's pushes (app/models/device.py).

    login                      -> token A   (a new FAMILY = one logged-in device)
    refresh with A             -> token B   (A is revoked, A.replaced_by = B)
    refresh with B             -> token C   ...
    logout                     -> the whole family is revoked

ROTATION + REUSE DETECTION (see Momentum / SpendWise 8A for the full story):
an old token presented again = someone is replaying it, so the whole family
is revoked and that device must log in again.

Only the SHA-256 HASH of the token is stored (see app/core/security.py).
"""

import uuid
from datetime import datetime
from typing import TYPE_CHECKING

from sqlalchemy import DateTime, ForeignKey, String
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.models.base import Base, TimestampMixin, UUIDPrimaryKeyMixin

if TYPE_CHECKING:
    from app.models.user import User


class RefreshToken(UUIDPrimaryKeyMixin, TimestampMixin, Base):
    __tablename__ = "refresh_tokens"

    user_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("users.id", ondelete="CASCADE"), index=True)

    # unique=True also creates the index every refresh uses to find its row.
    token_hash: Mapped[str] = mapped_column(String(64), unique=True)

    # All tokens descended from one login share a family id.
    family_id: Mapped[uuid.UUID] = mapped_column(index=True)

    # Phase 7B: the app installation this login belongs to (NULL: Swagger,
    # curl, an app that doesn't send the header). Kept through refreshes.
    installation_id: Mapped[uuid.UUID | None] = mapped_column(index=True)

    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))

    # Set when the token was used (rotated), or when its family was revoked.
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    # The token that replaced this one at rotation (an audit trail).
    replaced_by_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("refresh_tokens.id", ondelete="SET NULL")
    )

    user: Mapped["User"] = relationship(lazy="raise")

    def __repr__(self) -> str:
        return f"<RefreshToken family={self.family_id} revoked={self.revoked_at is not None}>"
