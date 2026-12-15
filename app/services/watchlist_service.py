"""
WatchlistService: the coins you starred, in your order (Phase 6A).

    list()                     the coins in order
    star(coin, at)             idempotent: starring twice changes nothing
    unstar(coin)               idempotent: unstarring twice is fine too
    move(coin, after)          put a coin right after another (None = to the top)
    import_items(items)        the phone's local stars, once, at first sign-in

EVERY CHANGE ANSWERS WITH THE WHOLE LIST. It's small (≤ 200 coins), and the
phone then simply replaces its copy: no "apply this delta" logic to get
wrong on two platforms. The array's order IS the order; the sort keys stay
on the server.

THE TWO APPS DISAGREED on where a new star goes (docs/ROADMAP.md): Android
shows newest first (ORDER BY added_at DESC), iOS appends at the end
(sortIndex = max + 1) and lets you drag. The server settles it once: the
list is the USER'S order, a new star goes to the end (iOS), and
`{"position": "TOP"}` puts it first for a phone that prefers newest first.

ONE WRITER PER PERSON AT A TIME. Every change starts by locking the user's
row (SELECT ... FOR UPDATE). Two phones starring at the same instant would
otherwise both read "the last key is W" and both write "X": harmless for
the order (ties are broken by coin id) but it leaves no room between them
for a later move. The lock costs nothing: one person's taps are seconds
apart. (RoamReady's sync locked the trip row for the same reason.)

KEYS THAT GROW: inserting again and again into the same gap adds a digit
each time. A move whose new key would be longer than REBALANCE_LENGTH, or
that finds no room at all (two equal keys), re-keys the whole list with
short fresh keys in the current order: the rare case pays, not every write.

Android analogy: a Room DAO behind a Repository, with @Transaction around
read-modify-write; here the transaction is the request's session.
"""

from dataclasses import dataclass
from datetime import datetime

from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core import clock
from app.core.config import settings
from app.core.exceptions import NotFoundError, NotInWatchlistError, WatchlistFullError
from app.domain.fractional_index import REBALANCE_LENGTH, InvalidKeyError, key_between, keys_between, keys_for
from app.models import Coin, User, WatchlistItem

TOP = "TOP"
BOTTOM = "BOTTOM"

SKIP_UNKNOWN_COIN = "UNKNOWN_COIN"
SKIP_FULL = "WATCHLIST_FULL"


@dataclass
class ImportItem:
    coin_id: str
    added_at: datetime | None = None


@dataclass
class ImportResult:
    items: list[WatchlistItem]
    imported: int
    already_there: int
    skipped: list[tuple[str, str]]  # (coin id, reason)


class WatchlistService:
    def __init__(self, db: AsyncSession, user: User):
        self.db = db
        self.user = user

    # ------------------------------------------------------------------ reading

    async def list(self) -> list[WatchlistItem]:
        rows = await self.db.execute(
            select(WatchlistItem)
            .where(WatchlistItem.user_id == self.user.id)
            .order_by(WatchlistItem.position, WatchlistItem.coin_id)
        )
        return list(rows.scalars())

    # ------------------------------------------------------------------ writing

    async def star(self, coin_id: str, at: str = BOTTOM) -> tuple[list[WatchlistItem], bool]:
        """Returns (the list, True when the coin was newly starred)."""
        await self._lock()
        await self._require_coin(coin_id)
        items = await self.list()
        for item in items:
            if item.coin_id == coin_id:
                return items, False  # already starred: it keeps its place
        if len(items) >= settings.watchlist_max_items:
            raise WatchlistFullError(
                f"Your watchlist is full ({settings.watchlist_max_items} coins). Remove one to add another."
            )
        if len(items) == 0:
            position = key_between(None, None)
        elif at == TOP:
            position = key_between(None, items[0].position)
        else:
            position = key_between(items[-1].position, None)
        self.db.add(WatchlistItem(user_id=self.user.id, coin_id=coin_id, position=position, added_at=clock.utc_now()))
        await self.db.flush()
        items = await self.list()
        if len(position) > REBALANCE_LENGTH:
            await self._rebalance(items)
        await self.db.commit()
        return items, True

    async def unstar(self, coin_id: str) -> list[WatchlistItem]:
        await self._lock()
        await self.db.execute(
            delete(WatchlistItem).where(WatchlistItem.user_id == self.user.id, WatchlistItem.coin_id == coin_id)
        )
        await self.db.commit()
        return await self.list()

    async def move(self, coin_id: str, after_coin_id: str | None) -> list[WatchlistItem]:
        """
        Put `coin_id` right after `after_coin_id` (None = first). The phone
        sends what it sees after a drag: "bitcoin now sits after ethereum".
        Moving a coin after itself, or to where it already is, changes nothing.
        """
        await self._lock()
        items = await self.list()
        moving = None
        others = []
        for item in items:
            if item.coin_id == coin_id:
                moving = item
            else:
                others.append(item)
        if moving is None:
            raise NotFoundError(f"'{coin_id}' isn't in your watchlist.")
        if after_coin_id == coin_id:
            return items

        # Where it goes among the OTHER coins: index of the gap.
        gap = 0
        if after_coin_id is not None:
            found = False
            for index, item in enumerate(others):
                if item.coin_id == after_coin_id:
                    gap = index + 1
                    found = True
                    break
            if not found:
                raise NotInWatchlistError(f"'{after_coin_id}' isn't in your watchlist.")

        before_key = others[gap - 1].position if gap > 0 else None
        after_key = others[gap].position if gap < len(others) else None
        # Already there? (its neighbours in the new order are its neighbours now)
        current_index = items.index(moving)
        if current_index == gap:
            return items

        try:
            position = key_between(before_key, after_key)
        except InvalidKeyError:
            position = None  # no room: two neighbours with the same key
        if position is None or len(position) > REBALANCE_LENGTH:
            new_order = others[:gap] + [moving] + others[gap:]
            await self._rebalance(new_order)
        else:
            moving.position = position
        await self.db.commit()
        return await self.list()

    async def import_items(self, wanted: list[ImportItem]) -> ImportResult:
        """
        The phone's local stars, in ITS display order, added after the
        server's own. Coins already starred keep their place (so running it
        twice imports nothing the second time). Unknown coin ids and coins
        beyond the limit are skipped and reported, not fatal: one odd id in
        an old phone's database must not lose the person's other stars.
        """
        await self._lock()
        items = await self.list()
        starred = set()
        for item in items:
            starred.add(item.coin_id)

        # The same coin twice in one upload: the first one counts.
        unique = []
        seen = set()
        for entry in wanted:
            if entry.coin_id not in seen:
                seen.add(entry.coin_id)
                unique.append(entry)
        candidate_ids = []
        for entry in unique:
            candidate_ids.append(entry.coin_id)
        known = await self._existing_coins(candidate_ids)

        skipped = []
        to_add = []
        already = 0
        room = settings.watchlist_max_items - len(items)
        for entry in unique:
            if entry.coin_id in starred:
                already = already + 1
            elif entry.coin_id not in known:
                skipped.append((entry.coin_id, SKIP_UNKNOWN_COIN))
            elif len(to_add) >= room:
                skipped.append((entry.coin_id, SKIP_FULL))
            else:
                to_add.append(entry)

        last_key = items[-1].position if items else None
        keys = keys_between(last_key, None, len(to_add))
        now = clock.utc_now()
        for entry, position in zip(to_add, keys):
            added_at = entry.added_at
            if added_at is None or added_at > now:
                added_at = now  # a phone clock in the future doesn't get to say "starred tomorrow"
            self.db.add(WatchlistItem(user_id=self.user.id, coin_id=entry.coin_id, position=position, added_at=added_at))
        await self.db.commit()
        return ImportResult(await self.list(), len(to_add), already, skipped)

    # ------------------------------------------------------------------ helpers

    async def _lock(self) -> None:
        """Serialize this person's watchlist writes (see the module docstring)."""
        await self.db.execute(select(User.id).where(User.id == self.user.id).with_for_update())

    async def _require_coin(self, coin_id: str) -> None:
        exists = await self.db.scalar(select(func.count()).select_from(Coin).where(Coin.id == coin_id))
        if not exists:
            raise NotFoundError(f"No coin with the id '{coin_id}'.")

    async def _existing_coins(self, coin_ids: list[str]) -> set[str]:
        if not coin_ids:
            return set()
        rows = await self.db.execute(select(Coin.id).where(Coin.id.in_(coin_ids)))
        return set(rows.scalars())

    async def _rebalance(self, ordered: list[WatchlistItem]) -> None:
        """Fresh short keys for the whole list, in this order (only rows whose key changes are written)."""
        fresh = keys_for(len(ordered))
        for item, position in zip(ordered, fresh):
            if item.position != position:
                item.position = position
        await self.db.flush()
