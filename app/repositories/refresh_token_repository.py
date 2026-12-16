"""
RefreshTokenRepository: queries for `refresh_tokens` (carried over from FlagKit).
Phase 7B: a session remembers its app installation (revoke_installation).
"""

import uuid
from datetime import datetime

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import RefreshToken


class RefreshTokenRepository:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def add(self, token: RefreshToken) -> RefreshToken:
        self.db.add(token)
        await self.db.flush()  # gives token.id, needed for replaced_by_id
        return token

    async def get_by_hash_for_update(self, token_hash: str) -> RefreshToken | None:
        """
        Find a token by its hash and LOCK the row (FOR UPDATE) until commit.

        Two refreshes with the same token at the same moment: the first locks
        the row and rotates it; the second WAITS here until the first commits,
        then reads revoked_at already set and is treated as a reuse.
        tests/test_auth.py fires two refreshes at once to prove it.

        populate_existing=True: overwrite any copy this session already has in
        memory with the freshly locked values (the identity-map gotcha).
        """
        statement = (
            select(RefreshToken)
            .where(RefreshToken.token_hash == token_hash)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        return (await self.db.scalars(statement)).first()

    async def revoke_family(self, family_id: uuid.UUID, now: datetime) -> None:
        """Revoke every still-active token of one login (one UPDATE statement)."""
        statement = (
            update(RefreshToken)
            .where(RefreshToken.family_id == family_id, RefreshToken.revoked_at.is_(None))
            .values(revoked_at=now)
        )
        await self.db.execute(statement)

    async def revoke_installation(self, installation_id: uuid.UUID, now: datetime) -> int:
        """
        End EVERY active session on one app installation, whoever it belongs
        to (Phase 7B). Called at login: one installation = one logged-in session.
        Returns how many tokens were revoked.
        """
        statement = (
            update(RefreshToken)
            .where(RefreshToken.installation_id == installation_id, RefreshToken.revoked_at.is_(None))
            .values(revoked_at=now)
        )
        result = await self.db.execute(statement)
        return result.rowcount
