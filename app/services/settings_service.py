"""
SettingsService: your currency and appearance, the same on every phone (Phase 6A).

    GET   the row, or the defaults when there is none yet (no write on read)
    PATCH only the fields sent; one upsert (INSERT ... ON CONFLICT DO UPDATE)

NO ROW UNTIL THE FIRST CHANGE. Creating the row at sign-up would need a
backfill for every account that already exists, and a row of defaults says
nothing. "No row = defaults" is one `if`.

PARTIAL UPDATES, LAST WRITE WINS PER FIELD. Phone A changes the currency
while phone B changes the appearance: both changes survive, because each
PATCH writes only its own field. The same field changed on two phones at
once: the later request wins, which is what a person expects from a
setting. (No ETag / If-Match: a version conflict on a setting would only
ask the person to choose between two answers they gave themselves.)
"""

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core import clock
from app.models import User, UserSettings
from app.models.account_data import DEFAULT_APPEARANCE, DEFAULT_CURRENCY


class SettingsService:
    def __init__(self, db: AsyncSession, user: User):
        self.db = db
        self.user = user

    async def read(self) -> UserSettings:
        row = await self.db.get(UserSettings, self.user.id)
        if row is None:
            # Not added to the session: a GET writes nothing.
            row = UserSettings(user_id=self.user.id, currency=DEFAULT_CURRENCY, appearance=DEFAULT_APPEARANCE)
            row.updated_at = None
        return row

    async def update(self, changes: dict[str, str]) -> UserSettings:
        """`changes`: only the fields the phone sent, e.g. {"currency": "EUR"}."""
        if not changes:
            return await self.read()
        # updated_at from OUR clock (as every other time we write), not the
        # database's: one clock per fact (the lesson of Phase 5's EXPIREAT).
        values = {"user_id": self.user.id, "updated_at": clock.utc_now()}
        values.update(changes)
        statement = insert(UserSettings).values(values)
        update_set = {}
        for field in changes:
            update_set[field] = statement.excluded[field]
        update_set["updated_at"] = statement.excluded.updated_at
        statement = statement.on_conflict_do_update(index_elements=[UserSettings.user_id], set_=update_set)
        await self.db.execute(statement)
        await self.db.commit()
        row = await self.db.scalar(
            select(UserSettings).where(UserSettings.user_id == self.user.id).execution_options(populate_existing=True)
        )
        return row
