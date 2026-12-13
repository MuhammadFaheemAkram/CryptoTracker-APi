"""
The `users` table: one row per CryptoTracker account.

An account is OPTIONAL: anyone can open the app and watch the market. You
sign up when you want your watchlist, portfolio and alerts (Phases 6-7) kept
on the server, to survive a new phone and to let alerts fire while the app is
closed.

    email     private: only the owner sees it (GET /me)
    name      "Sara Ahmed", shown in member lists
    hashed_password   NEVER the password itself, only its Argon2 hash

No roles: every account owns only its own data, and the market is the same
for everyone.
"""

from datetime import datetime

from sqlalchemy import DateTime, String
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base, TimestampMixin, UUIDPrimaryKeyMixin


class User(UUIDPrimaryKeyMixin, TimestampMixin, Base):
    __tablename__ = "users"

    # Stored lower-case (the schema normalizes it), so UNIQUE is enough to stop
    # "Ali@x.com" and "ali@x.com" from both registering. 320 = max email length.
    email: Mapped[str] = mapped_column(String(320), unique=True)
    name: Mapped[str] = mapped_column(String(50))
    hashed_password: Mapped[str] = mapped_column(String(255))

    # A disabled account can't use the API (403), but its data is kept.
    disabled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    @property
    def is_active(self) -> bool:
        return self.disabled_at is None

    def __repr__(self) -> str:
        return f"<User {self.email}>"
