"""MeService: your own account (GET /me is answered from the token's user directly)."""

from sqlalchemy.ext.asyncio import AsyncSession

from app.models import User
from app.schemas import MeUpdate


class MeService:
    def __init__(self, db: AsyncSession, user: User):
        self.db = db
        self.user = user

    async def update(self, data: MeUpdate) -> User:
        self.user.name = data.name
        await self.db.commit()
        return self.user
