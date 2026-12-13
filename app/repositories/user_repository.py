"""UserRepository: queries for the `users` table."""

import uuid

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import User


class UserRepository:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def get_by_id(self, user_id: uuid.UUID) -> User | None:
        return await self.db.get(User, user_id)

    async def get_by_email(self, email: str) -> User | None:
        """`email` must already be lower-case (the schemas normalize it)."""
        return (await self.db.scalars(select(User).where(User.email == email))).first()

    async def add(self, user: User) -> User:
        self.db.add(user)  # remembers the object: no database work, no await
        await self.db.flush()  # sends the INSERT now (inside the open transaction)
        return user
