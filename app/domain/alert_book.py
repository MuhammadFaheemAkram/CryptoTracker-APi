"""
THE ALERT BOOK: every watched alert, in memory, sorted so that a price finds
the alerts it fires with a binary search (Phase 7A). Pure: no database, no
clock, no I/O. The ingester's leader owns one (app/ingester/alerts.py).

THE PROBLEM
100,000 alerts, thousands of ticks a second. Looping over every alert on
every tick is 100,000 comparisons per tick: far too slow. But a tick only
concerns ONE coin, and for one coin the question "which alerts does this
price fire?" has a sorted answer:

    Bitcoin, in EUR, "fire when the price RISES to":   60,000  62,000  65,000  70,000
                                                                  ^ price now 64,100
    -> every level <= the price fires: 60,000 and 62,000 (a prefix of the list)

Why "every level at or below the price" and not "the levels crossed between
the last price and this one"? Because an ARMED alert's condition was not
met when it was armed. So any armed "rises to" level that is now at or
below the price was crossed, however big the jump was: 61,000 -> 64,100 in
one tick fires 62,000 as well, and nothing is missed. Each fired alert
LEAVES the list, so it can't fire again on the next tick.

    bisect_right(levels, price)  -> how many levels are <= price: O(log n)
    taking them                  -> O(k) for the k alerts that fire

LANES
One coin has a lane per axis it is watched on:
    ("price", "EUR")  prices in euros: USD price × today's EUR rate
    ("price", "USD")  ...
    ("pct", None)     the 24 h change in percent
Each lane has four ladders:
    rising     armed PRICE_ABOVE / CHANGE_UP: fire when value >= level
    falling    armed PRICE_BELOW / CHANGE_DOWN: fire when value <= level
    rearm_low  fired, repeating, "rising" alerts: armed again when the
               value falls back to level = target - margin
    rearm_high fired, repeating, "falling" alerts: armed again when the
               value climbs back to level = target + margin
The margin (hysteresis) is why a price wobbling on the line notifies once,
not every second (app/models/alert.py).

VERSIONS
Every alert carries its database version. The book never lets an OLDER
version replace a newer one, so the order in which updates arrive (a sync,
a firing's result) doesn't matter.

Android analogy: a sorted index like Room's, kept in memory: the work is a
lookup, not a scan.
"""

import bisect
import uuid
from dataclasses import dataclass, field
from decimal import Decimal

from app.domain.money import MONEY_CONTEXT
from app.models.alert import ACTIVE, CHANGE_DOWN, CHANGE_KINDS, PRICE_KINDS, RISING_KINDS

# Hysteresis: how far a repeating alert's value must move back before it can fire again.
REARM_PRICE_FRACTION = Decimal("0.005")  # 0.5 % of the target price
REARM_PCT_POINTS = Decimal(1)  # 1 percentage point

PRICE_AXIS = "price"
PCT_AXIS = "pct"


@dataclass(frozen=True, slots=True)
class WatchedAlert:
    """One alert as the engine sees it (the columns it needs, and the coin's name for the message)."""

    id: uuid.UUID
    version: int
    user_id: uuid.UUID
    coin_id: str
    kind: str
    target: Decimal  # the price (in `currency`) or the percentage (always positive)
    currency: str | None  # None for a change alert
    repeat: bool
    status: str
    armed: bool
    coin_name: str = ""
    coin_symbol: str = ""

    @property
    def rising(self) -> bool:
        return self.kind in RISING_KINDS

    @property
    def lane(self) -> tuple[str, str | None]:
        if self.kind in PRICE_KINDS:
            return (PRICE_AXIS, self.currency)
        return (PCT_AXIS, None)

    def fire_level(self) -> Decimal:
        """The value on its lane at which it fires (a fall of 5 % is -5 on the pct lane)."""
        if self.kind == CHANGE_DOWN:
            return -self.target
        return self.target

    def rearm_level(self) -> Decimal:
        """The value at which a fired repeating alert is armed again."""
        level = self.fire_level()
        if self.kind in CHANGE_KINDS:
            margin = REARM_PCT_POINTS
        else:
            margin = MONEY_CONTEXT.multiply(self.target, REARM_PRICE_FRACTION)
        if self.rising:
            return level - margin
        return level + margin


@dataclass(frozen=True, slots=True)
class Firing:
    """An alert the price fired, with the value that fired it."""

    alert: WatchedAlert
    value: Decimal  # on the alert's lane: the price in its currency, or the 24 h %


@dataclass
class Crossings:
    fired: list[Firing] = field(default_factory=list)
    rearmed: list[WatchedAlert] = field(default_factory=list)


class Ladder:
    """
    Levels in ascending order, each with an alert id. Two parallel lists, so
    bisect works on the levels alone (equal levels are fine: ids tell them apart).
    """

    def __init__(self):
        self.levels: list[Decimal] = []
        self.ids: list[uuid.UUID] = []

    def __len__(self) -> int:
        return len(self.levels)

    def add(self, level: Decimal, alert_id: uuid.UUID) -> None:
        index = bisect.bisect_right(self.levels, level)
        self.levels.insert(index, level)
        self.ids.insert(index, alert_id)

    def remove(self, level: Decimal, alert_id: uuid.UUID) -> bool:
        index = bisect.bisect_left(self.levels, level)
        while index < len(self.levels) and self.levels[index] == level:
            if self.ids[index] == alert_id:
                del self.levels[index]
                del self.ids[index]
                return True
            index = index + 1
        return False

    def take_at_most(self, value: Decimal) -> list[uuid.UUID]:
        """Remove and return every id whose level is <= value (a prefix)."""
        end = bisect.bisect_right(self.levels, value)
        if end == 0:
            return []
        taken = self.ids[:end]
        del self.levels[:end]
        del self.ids[:end]
        return taken

    def take_at_least(self, value: Decimal) -> list[uuid.UUID]:
        """Remove and return every id whose level is >= value (a suffix)."""
        start = bisect.bisect_left(self.levels, value)
        if start == len(self.levels):
            return []
        taken = self.ids[start:]
        del self.levels[start:]
        del self.ids[start:]
        return taken


class Lane:
    def __init__(self):
        self.rising = Ladder()
        self.falling = Ladder()
        self.rearm_low = Ladder()
        self.rearm_high = Ladder()

    def is_empty(self) -> bool:
        return len(self.rising) + len(self.falling) + len(self.rearm_low) + len(self.rearm_high) == 0


# Where an alert sits: which ladder, at which level (to remove it again).
ARMED = "armed"
WAITING = "waiting"  # fired, repeating: waiting to be armed again
PENDING = "pending"  # fired or re-armed in memory; the database hasn't confirmed yet


class AlertBook:
    def __init__(self):
        self._lanes: dict[str, dict[tuple[str, str | None], Lane]] = {}
        self._alerts: dict[uuid.UUID, WatchedAlert] = {}
        self._placement: dict[uuid.UUID, tuple[str, Decimal]] = {}
        # The newest version seen per id: an older one is never applied again.
        self._versions: dict[uuid.UUID, int] = {}

    def __len__(self) -> int:
        return len(self._alerts)

    def counts(self) -> dict[str, int]:
        result = {ARMED: 0, WAITING: 0, PENDING: 0}
        for where, _ in self._placement.values():
            result[where] = result[where] + 1
        return result

    def get(self, alert_id: uuid.UUID) -> WatchedAlert | None:
        return self._alerts.get(alert_id)

    def coins(self) -> set[str]:
        return set(self._lanes)

    # ------------------------------------------------------------ changes

    def put(self, alert: WatchedAlert) -> bool:
        """
        Add or replace an alert (from the database). An older version than
        one already seen is ignored. Returns True when the book changed.
        """
        known = self._versions.get(alert.id)
        if known is not None and alert.version < known:
            return False
        if known is not None and alert.version == known and alert.id in self._alerts:
            # The same version again (the sync re-reads its last seconds):
            # already placed, or PENDING because a price just fired it. A
            # pending one must stay out of its ladder, or the next tick would
            # fire it a second time before the database has answered.
            return False
        self._unplace(alert.id)
        self._versions[alert.id] = alert.version
        if alert.status != ACTIVE:
            self._alerts.pop(alert.id, None)  # paused or done: not watched
            return True
        lane = self._lane(alert.coin_id, alert.lane)
        if alert.armed:
            level = alert.fire_level()
            if alert.rising:
                lane.rising.add(level, alert.id)
            else:
                lane.falling.add(level, alert.id)
            self._placement[alert.id] = (ARMED, level)
        else:
            level = alert.rearm_level()
            if alert.rising:
                lane.rearm_low.add(level, alert.id)
            else:
                lane.rearm_high.add(level, alert.id)
            self._placement[alert.id] = (WAITING, level)
        self._alerts[alert.id] = alert
        return True

    def forget_if_version(self, alert_id: uuid.UUID, version: int) -> None:
        """
        The database refused a firing or a re-arming made at `version`: the
        alert changed or is gone. Forget it, unless a newer version has
        arrived meanwhile (a sync already knows better).
        """
        if self._versions.get(alert_id) == version:
            self._unplace(alert_id)
            self._alerts.pop(alert_id, None)

    def remove(self, alert_id: uuid.UUID) -> None:
        self._unplace(alert_id)
        self._alerts.pop(alert_id, None)

    # ------------------------------------------------------------ prices

    def check(self, coin_id: str, price_usd: Decimal, change_pct: Decimal, rates: dict[str, Decimal]) -> Crossings:
        """
        A new price for one coin: the alerts it fires and the repeating ones
        it arms again. Both leave their ladders and are PENDING until the
        database confirms (fired / armed) or refuses (forget_if_version).
        """
        crossings = Crossings()
        lanes = self._lanes.get(coin_id)
        if lanes is None:
            return crossings
        for (axis, currency), lane in lanes.items():
            if axis == PCT_AXIS:
                value = change_pct
            else:
                rate = rates.get(currency or "")
                if rate is None:
                    continue  # no rate for that currency yet: nothing can be judged
                value = MONEY_CONTEXT.multiply(price_usd, rate)
            for alert_id in lane.rising.take_at_most(value) + lane.falling.take_at_least(value):
                self._placement[alert_id] = (PENDING, value)
                crossings.fired.append(Firing(self._alerts[alert_id], value))
            for alert_id in lane.rearm_low.take_at_least(value) + lane.rearm_high.take_at_most(value):
                self._placement[alert_id] = (PENDING, value)
                crossings.rearmed.append(self._alerts[alert_id])
        return crossings

    # ------------------------------------------------------------ inside

    def _lane(self, coin_id: str, key: tuple[str, str | None]) -> Lane:
        lanes = self._lanes.setdefault(coin_id, {})
        lane = lanes.get(key)
        if lane is None:
            lane = Lane()
            lanes[key] = lane
        return lane

    def _unplace(self, alert_id: uuid.UUID) -> None:
        placement = self._placement.pop(alert_id, None)
        alert = self._alerts.get(alert_id)
        if placement is None or alert is None:
            return
        where, level = placement
        if where == PENDING:
            return  # already out of every ladder
        lanes = self._lanes.get(alert.coin_id)
        if lanes is None:
            return
        lane = lanes.get(alert.lane)
        if lane is None:
            return
        if where == ARMED:
            ladder = lane.rising if alert.rising else lane.falling
        else:
            ladder = lane.rearm_low if alert.rising else lane.rearm_high
        ladder.remove(level, alert_id)
        if lane.is_empty():
            del lanes[alert.lane]
            if len(lanes) == 0:
                del self._lanes[alert.coin_id]
