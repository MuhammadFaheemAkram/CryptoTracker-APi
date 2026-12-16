"""
The leader's alert reads and writes (Phase 7A), on the leader's own
connection (app/ingester/leader.py): if the lock is gone, so is the
connection, and a firing can't land from an ingester that no longer leads.

    load_alert_pages(lock)           every ACTIVE alert, page by page (a new leader; every 10 minutes)
    load_changed_alerts(lock, since) what changed since (every second)
    fire(lock, firings, now)         ONE statement: the alerts AND their notifications
    rearm(lock, alerts, now)         repeating alerts armed again
    load_rates(lock, today)          today's FX rates (prices in each alert's currency)

EXACTLY ONCE, IN ONE STATEMENT
The leader's connection runs in AUTOCOMMIT (each statement is its own
transaction). A firing must change the alert AND write the notification
together, or neither: a data-modifying CTE does both in one statement.

    WITH f AS (the firings, as arrays -> rows),
         fired AS (UPDATE price_alerts ... WHERE version = f.version
                                                AND status = 'ACTIVE' AND armed
                   RETURNING ...),
         notified AS (INSERT INTO notifications SELECT ... FROM fired JOIN f)
    SELECT ... FROM fired

Only alerts that still match (same version, still active, still armed) are
in `fired`, and only those get a notification. An alert edited, paused or
deleted a millisecond earlier simply isn't fired. A second leader, a retry,
a stale copy in memory: all end at this WHERE, which PostgreSQL evaluates
under the row's lock.

THE PUSH OUTBOX IS THE SAME ROW (Phase 7B): the notification is inserted
with push_state = 'PENDING' (app/models/alert.py), so "fired" and "to be
pushed" commit together. After the statement, the watcher tells Redis
(app/ingester/announcer.py): the worker pushes, the API's stream relays.
If that message is lost, the worker's sweeper still finds the PENDING row.
"""

import json
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal

from sqlalchemy import text

from app.domain.alert_book import WatchedAlert
from app.ingester.leader import LeaderLock
from app.models.account_data import QUOTE_CURRENCIES
from app.services.fx import BASE_CURRENCY, RATES_ON_SQL

ALERT_COLUMNS = """
    a.id, a.version, a.user_id, a.coin_id, a.kind, a.target_price, a.currency, a.target_pct,
    a.repeat, a.status, a.armed, c.name AS coin_name, c.symbol AS coin_symbol
"""

# One page of the full load, in id order (keyset: the primary key's index).
LOAD_ACTIVE_PAGE_SQL = text(
    f"""
SELECT {ALERT_COLUMNS}
FROM price_alerts a JOIN coins c ON c.id = a.coin_id
WHERE a.status = 'ACTIVE' AND a.id > :after
ORDER BY a.id
LIMIT :page_size
"""
)
# Measured: 100,000 alerts in ONE query held the leader's only connection
# for 370 ms. The lock check (every second) waits for that connection and
# gives up after 2 s, so at ~550,000 alerts the leader would have stepped
# down at every reload. Pages keep each hold short (scripts/measure_alerts.py).
LOAD_PAGE_SIZE = 5_000
ZERO_ID = uuid.UUID(int=0)

# Every status: a paused alert must LEAVE the book, so the sync needs to see it.
LOAD_CHANGED_SQL = text(
    f"""
SELECT {ALERT_COLUMNS}
FROM price_alerts a JOIN coins c ON c.id = a.coin_id
WHERE a.updated_at > :since
"""
)

FIRE_SQL = text(
    """
WITH f AS (
    SELECT *
    FROM unnest(
        CAST(:alert_ids AS uuid[]), CAST(:versions AS bigint[]), CAST(:alert_values AS numeric[]),
        CAST(:notification_ids AS uuid[]), CAST(:titles AS text[]), CAST(:bodies AS text[]),
        CAST(:data AS text[]), CAST(:quoted_at AS timestamptz[])
    ) AS f(alert_id, version, value, notification_id, title, body, data, quoted_at)
),
fired AS (
    UPDATE price_alerts AS a
    SET status = CASE WHEN a.repeat THEN 'ACTIVE' ELSE 'TRIGGERED' END,
        armed = false,
        version = a.version + 1,
        trigger_count = a.trigger_count + 1,
        last_triggered_at = :now,
        last_triggered_value = f.value,
        updated_at = :now
    FROM f
    WHERE a.id = f.alert_id AND a.version = f.version AND a.status = 'ACTIVE' AND a.armed
    RETURNING a.id, a.user_id, a.coin_id, a.version, a.status
),
notified AS (
    INSERT INTO notifications (id, user_id, alert_id, coin_id, kind, title, body, data, quoted_at, created_at,
                               push_state, push_attempts, push_next_at)
    SELECT f.notification_id, fired.user_id, fired.id, fired.coin_id, 'PRICE_ALERT',
           f.title, f.body, CAST(f.data AS jsonb), f.quoted_at, :now,
           'PENDING', 0, :push_sweep_at
    FROM fired JOIN f ON f.alert_id = fired.id
)
SELECT fired.id, fired.version, fired.status FROM fired
"""
)

# No "AND NOT a.armed" here, on purpose: the version already says the row
# is exactly as the engine saw it (unarmed). Measured: with statistics taken
# while every alert was armed (the usual state, and a crash changes it in a
# second), PostgreSQL expects ~0 unarmed rows, puts them on the outside of a
# nested loop and rescans the 1,000 ids for each: 109 ms instead of 20.
REARM_SQL = text(
    """
UPDATE price_alerts AS a
SET armed = true, version = a.version + 1, updated_at = :now
FROM unnest(CAST(:alert_ids AS uuid[]), CAST(:versions AS bigint[])) AS f(alert_id, version)
WHERE a.id = f.alert_id AND a.version = f.version AND a.status = 'ACTIVE'
RETURNING a.id, a.version
"""
)


@dataclass(frozen=True)
class FireRequest:
    """One firing, ready for the statement."""

    alert: WatchedAlert
    value: Decimal
    notification_id: uuid.UUID
    title: str
    body: str
    data: dict
    quoted_at: datetime


def alert_from_row(row) -> WatchedAlert:
    if row.target_price is not None:
        target = row.target_price
    else:
        target = row.target_pct
    return WatchedAlert(
        id=row.id,
        version=row.version,
        user_id=row.user_id,
        coin_id=row.coin_id,
        kind=row.kind,
        target=target,
        currency=row.currency,
        repeat=row.repeat,
        status=row.status,
        armed=row.armed,
        coin_name=row.coin_name,
        coin_symbol=row.coin_symbol,
    )


async def load_alert_pages(lock: LeaderLock, page_size: int = LOAD_PAGE_SIZE) -> AsyncIterator[list[WatchedAlert]]:
    """Every ACTIVE alert, a page at a time: the connection is free between pages."""
    after = ZERO_ID
    while True:
        rows = await lock.fetch_all(LOAD_ACTIVE_PAGE_SQL, {"after": after, "page_size": page_size})
        page = []
        for row in rows:
            page.append(alert_from_row(row))
        if len(page) > 0:
            yield page
        if len(rows) < page_size:
            return
        after = rows[-1].id


async def load_alerts(lock: LeaderLock) -> list[WatchedAlert]:
    """All of them in one list (tests and scripts)."""
    alerts = []
    async for page in load_alert_pages(lock):
        alerts.extend(page)
    return alerts


async def load_changed_alerts(lock: LeaderLock, since: datetime) -> list[WatchedAlert]:
    alerts = []
    for row in await lock.fetch_all(LOAD_CHANGED_SQL, {"since": since}):
        alerts.append(alert_from_row(row))
    return alerts


async def fire(
    lock: LeaderLock, requests: list[FireRequest], now: datetime, push_sweep_after: timedelta = timedelta(seconds=5)
) -> dict[uuid.UUID, tuple[int, str]]:
    """
    Fire what still may fire. Returns {alert id: (its new version, its new
    status)} for those that did. `push_sweep_after`: when the worker's sweeper
    may take the notification if the queued job hasn't (Phase 7B).
    """
    if len(requests) == 0:
        return {}
    parameters = {
        "alert_ids": [],
        "versions": [],
        "alert_values": [],
        "notification_ids": [],
        "titles": [],
        "bodies": [],
        "data": [],
        "quoted_at": [],
        "now": now,
        "push_sweep_at": now + push_sweep_after,
    }
    for request in requests:
        parameters["alert_ids"].append(request.alert.id)
        parameters["versions"].append(request.alert.version)
        parameters["alert_values"].append(request.value)
        parameters["notification_ids"].append(request.notification_id)
        parameters["titles"].append(request.title)
        parameters["bodies"].append(request.body)
        parameters["data"].append(json.dumps(request.data))
        parameters["quoted_at"].append(request.quoted_at)
    result = {}
    for row in await lock.fetch_all(FIRE_SQL, parameters):
        result[row.id] = (row.version, row.status)
    return result


async def rearm(lock: LeaderLock, alerts: list[WatchedAlert], now: datetime) -> dict[uuid.UUID, int]:
    """Arm again what may be. Returns {alert id: its new version} for those that were."""
    if len(alerts) == 0:
        return {}
    alert_ids = []
    versions = []
    for alert in alerts:
        alert_ids.append(alert.id)
        versions.append(alert.version)
    result = {}
    for row in await lock.fetch_all(REARM_SQL, {"alert_ids": alert_ids, "versions": versions, "now": now}):
        result[row.id] = row.version
    return result


async def load_rates(lock: LeaderLock, today: date) -> dict[str, Decimal]:
    """Today's rates (1 USD = rate × currency); USD is always 1. Phase 6A's query."""
    rates = {BASE_CURRENCY: Decimal(1)}
    for quote, _day, rate in await lock.fetch_all(RATES_ON_SQL, {"day": today, "quotes": list(QUOTE_CURRENCIES)}):
        rates[quote] = rate
    return rates
