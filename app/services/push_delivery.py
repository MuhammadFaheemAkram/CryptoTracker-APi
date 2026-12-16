"""
PUSHING THE NOTIFICATIONS (Phase 7B): the worker's side of the outbox.

    claim_by_ids(ids)   the job the ingester queued after a flush: these rows, now
    claim_due()         the sweeper (every 5 s): rows nobody took (a lost Redis
                        message, a worker that died mid-send, a retry that's due),
                        after expiring what's too old and failing what tried enough
    deliver(rows)       one FCM call for all of them, then ONE statement that
                        records every row's outcome

THE ROW'S STATES (app/models/alert.py has the picture)
    claim:     PENDING -> SENDING, attempts + 1, push_next_at = now + lease (60 s)
    deliver:   SENT     at least one of the person's devices accepted it
               SKIPPED  the person has no device with a push token
               PENDING  only temporary errors: again after 2, 4, 8 ... s (at most 60)
               FAILED   every device refused for good, or the last attempt failed
    sweeper:   PENDING/SENDING older than 10 minutes -> EXPIRED

WHY CLAIM FIRST, IN ITS OWN TRANSACTION
The claim commits before the FCM call, so no transaction (and no row lock)
stays open while we wait for Google. Two workers can't both claim a row:
the UPDATE only matches `push_state = 'PENDING'` (or a lease that ran out),
and PostgreSQL re-checks that under the row's lock.

AT LEAST ONCE, SHOWN ONCE
A worker that dies after FCM accepted but before it recorded SENT leaves a
SENDING row; its lease runs out and the sweeper sends it again. Exactly-once
delivery to a phone isn't possible over a network (the "two generals"); what
IS possible is that the phone shows it once: the collapse key (the alert's
id) makes the second notification REPLACE the first.

ONE PUSH PER PERSON PER DELIVERY
When one delivery holds several notifications for the same person (a crash
fires their "BTC below 40k", "ETH below 2k" and "SOL down 10 %" in the same
moment), they get ONE push, "3 price alerts", listing them. The phone buzzes
once; the app's list has all three.
"""

import logging
import time
import uuid
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core import clock
from app.core.config import settings
from app.core.metrics import FCM_SEND
from app.core.tracing import span
from app.core.push import PushMessage, PushResult, PushSender
from app.models.alert import PUSH_FAILED, PUSH_PENDING, PUSH_SENT, PUSH_SKIPPED
from app.services.device_service import forget_dead_tokens

logger = logging.getLogger(__name__)

# The most rows one sweep takes (the next sweep takes the rest, 5 s later).
SWEEP_LIMIT = 2_000
# A summary push lists this many titles, then "and N more".
SUMMARY_TITLES = 3

CLAIMED_COLUMNS = "n.id, n.user_id, n.alert_id, n.coin_id, n.title, n.body, n.created_at, n.push_attempts"

CLAIM_BY_IDS_SQL = text(
    f"""
UPDATE notifications AS n
SET push_state = 'SENDING', push_attempts = n.push_attempts + 1, push_next_at = :lease_until
WHERE n.id = ANY(CAST(:ids AS uuid[])) AND n.push_state = 'PENDING' AND n.created_at >= :cutoff
RETURNING {CLAIMED_COLUMNS}
"""
)

# Both read only the rows still to push, through the partial index on push_next_at.
EXPIRE_SQL = text(
    """
UPDATE notifications
SET push_state = 'EXPIRED', pushed_at = :now, push_next_at = NULL, push_note = 'not pushed in time'
WHERE push_state IN ('PENDING', 'SENDING') AND push_next_at <= :now AND created_at < :cutoff
"""
)
GIVE_UP_SQL = text(
    """
UPDATE notifications
SET push_state = 'FAILED', pushed_at = :now, push_next_at = NULL,
    push_note = COALESCE(push_note, 'the worker stopped while sending')
WHERE push_state IN ('PENDING', 'SENDING') AND push_next_at <= :now AND push_attempts >= :max_attempts
"""
)
CLAIM_DUE_SQL = text(
    f"""
WITH due AS (
    SELECT id FROM notifications
    WHERE push_state IN ('PENDING', 'SENDING') AND push_next_at <= :now
    ORDER BY push_next_at
    LIMIT :limit
    FOR UPDATE SKIP LOCKED
)
UPDATE notifications AS n
SET push_state = 'SENDING', push_attempts = n.push_attempts + 1, push_next_at = :lease_until
FROM due
WHERE n.id = due.id
RETURNING {CLAIMED_COLUMNS}
"""
)

TOKENS_SQL = text(
    """
SELECT user_id, push_token FROM devices
WHERE user_id = ANY(CAST(:user_ids AS uuid[])) AND push_token IS NOT NULL
ORDER BY user_id, last_seen_at DESC
"""
)

# Every row's outcome in ONE statement (a crash's 2,000 rows: one round trip).
RECORD_SQL = text(
    """
UPDATE notifications AS n
SET push_state = r.state, push_note = r.note, push_next_at = r.next_at,
    pushed_at = CASE WHEN r.state = 'PENDING' THEN NULL ELSE CAST(:now AS timestamptz) END
FROM unnest(CAST(:ids AS uuid[]), CAST(:states AS text[]), CAST(:notes AS text[]), CAST(:next_at AS timestamptz[]))
     AS r(id, state, note, next_at)
WHERE n.id = r.id AND n.push_state = 'SENDING'
"""
)


@dataclass(frozen=True)
class Claimed:
    """A notification this worker now holds (SENDING)."""

    id: uuid.UUID
    user_id: uuid.UUID
    alert_id: uuid.UUID | None
    coin_id: str
    title: str
    body: str
    created_at: datetime
    attempts: int


@dataclass
class DeliveryReport:
    notifications: int = 0
    pushes: int = 0  # messages handed to FCM (one per device)
    sent: int = 0  # notifications SENT
    skipped: int = 0
    failed: int = 0
    retrying: int = 0
    dead_tokens: int = 0
    states: dict[uuid.UUID, str] = field(default_factory=dict)

    def __str__(self) -> str:
        return (
            f"{self.notifications} notifications, {self.pushes} pushes: {self.sent} sent, {self.skipped} without devices, "
            f"{self.failed} failed, {self.retrying} to retry, {self.dead_tokens} dead tokens removed"
        )


def claimed_from(rows) -> list[Claimed]:
    claimed = []
    for row in rows:
        claimed.append(
            Claimed(
                id=row.id, user_id=row.user_id, alert_id=row.alert_id, coin_id=row.coin_id,
                title=row.title, body=row.body, created_at=row.created_at, attempts=row.push_attempts,
            )
        )
    return claimed


def lease_until(now: datetime) -> datetime:
    return now + timedelta(seconds=settings.push_lease_seconds)


def expiry_cutoff(now: datetime) -> datetime:
    return now - timedelta(seconds=settings.push_expiry_seconds)


async def claim_by_ids(db: AsyncSession, ids: list[uuid.UUID], now: datetime) -> list[Claimed]:
    """The queued job: these rows, if still PENDING and not too old. Commits (the claim must be visible)."""
    rows = (await db.execute(CLAIM_BY_IDS_SQL, {"ids": ids, "lease_until": lease_until(now), "cutoff": expiry_cutoff(now)})).all()
    await db.commit()
    return claimed_from(rows)


async def claim_due(db: AsyncSession, now: datetime, limit: int = SWEEP_LIMIT) -> tuple[list[Claimed], int, int]:
    """The sweeper: expire, give up, then claim what's due. Returns (claimed, expired, given up). Commits."""
    expired = (await db.execute(EXPIRE_SQL, {"now": now, "cutoff": expiry_cutoff(now)})).rowcount
    given_up = (await db.execute(GIVE_UP_SQL, {"now": now, "max_attempts": settings.push_max_attempts})).rowcount
    rows = (await db.execute(CLAIM_DUE_SQL, {"now": now, "lease_until": lease_until(now), "limit": limit})).all()
    await db.commit()
    return claimed_from(rows), expired, given_up


def retry_delay(attempts: int) -> timedelta:
    """2, 4, 8, 16, 32, then 60 s: FCM's "temporary" usually means seconds."""
    return timedelta(seconds=min(2**attempts, 60))


def messages_for(person: list[Claimed], tokens: list[str]) -> list[PushMessage]:
    """One person's notifications of this delivery -> one push per device (a summary if several)."""
    newest = max(person, key=lambda one: one.created_at)
    if len(person) <= settings.push_summary_above:
        title = newest.title
        body = newest.body
        data = {"type": "alert", "notificationId": str(newest.id), "coinId": newest.coin_id}
        if newest.alert_id is not None:
            data["alertId"] = str(newest.alert_id)
        # The alert's id: its next firing replaces this one on the phone, and
        # a push sent twice (a lost lease) shows once.
        collapse_key = f"alert-{newest.alert_id or newest.id}"
    else:
        ordered = sorted(person, key=lambda one: one.created_at, reverse=True)
        titles = []
        for one in ordered[:SUMMARY_TITLES]:
            titles.append(one.title)
        body = " · ".join(titles)
        if len(ordered) > SUMMARY_TITLES:
            body = body + f" and {len(ordered) - SUMMARY_TITLES} more"
        title = f"{len(ordered)} price alerts"
        data = {"type": "alerts", "count": str(len(ordered)), "notificationId": str(newest.id)}
        collapse_key = f"alerts-{newest.id}"
    messages = []
    for token in tokens:
        messages.append(
            PushMessage(
                token=token, title=title, body=body, data=data,
                collapse_key=collapse_key, ttl_seconds=settings.push_ttl_seconds,
            )
        )
    return messages


async def deliver(db: AsyncSession, sender: PushSender, claimed: list[Claimed]) -> DeliveryReport:
    """
    Push what this worker claimed and record every outcome. Commits.
    pushed_at is when FCM ANSWERED (so trigger -> pushed includes Google's
    round trip), and a retry is timed from then.
    """
    report = DeliveryReport(notifications=len(claimed))
    if len(claimed) == 0:
        return report

    by_person: dict[uuid.UUID, list[Claimed]] = defaultdict(list)
    for one in claimed:
        by_person[one.user_id].append(one)
    tokens: dict[uuid.UUID, list[str]] = defaultdict(list)
    for user_id, token in (await db.execute(TOKENS_SQL, {"user_ids": list(by_person)})).all():
        tokens[user_id].append(token)
    await db.rollback()  # no transaction stays open while FCM answers

    messages: list[PushMessage] = []
    owners: list[uuid.UUID] = []  # messages[i] is for owners[i]
    for user_id, person in by_person.items():
        for message in messages_for(person, tokens.get(user_id, [])):
            messages.append(message)
            owners.append(user_id)
    report.pushes = len(messages)

    results: list[PushResult] = []
    if len(messages) > 0:
        started = time.perf_counter()
        try:
            with span("fcm.send", {"push.messages": len(messages)}):
                results = await sender.send(messages)
            FCM_SEND.observe(time.perf_counter() - started)  # Phase 8: Google's round trip
        except Exception as error:  # FCM unreachable, a transport error: every push is "try again"
            logger.warning("Push delivery failed (%s: %s): every notification will be retried.", type(error).__name__, error)
            results = []
            for message in messages:
                results.append(PushResult(token=message.token, ok=False, retry=True, error=type(error).__name__))

    now = clock.utc_now()  # FCM has answered
    per_person: dict[uuid.UUID, list[PushResult]] = defaultdict(list)
    dead: list[str] = []
    for owner, result in zip(owners, results):
        per_person[owner].append(result)
        if result.dead_token:
            dead.append(result.token)
        elif not result.ok:
            logger.warning("Push to ...%s failed: %s", result.token[-6:], result.error)

    ids, states, notes, next_at = [], [], [], []
    for user_id, person in by_person.items():
        outcomes = per_person.get(user_id, [])
        ok = 0
        retry = False
        last_error = None
        for result in outcomes:
            if result.ok:
                ok = ok + 1
            else:
                last_error = result.error
                if result.retry:
                    retry = True
        summary = ""
        if len(person) > settings.push_summary_above:
            summary = f", in a summary of {len(person)}"
        for one in person:
            when = None
            if len(outcomes) == 0:
                state, note = PUSH_SKIPPED, "no device with notifications on"
                report.skipped = report.skipped + 1
            elif ok > 0:
                state, note = PUSH_SENT, f"{ok} of {len(outcomes)} devices{summary}"
                report.sent = report.sent + 1
            elif retry and one.attempts < settings.push_max_attempts:
                state, note = PUSH_PENDING, (last_error or "temporary error")[:200]
                when = now + retry_delay(one.attempts)
                report.retrying = report.retrying + 1
            else:
                state, note = PUSH_FAILED, (last_error or "refused")[:200]
                report.failed = report.failed + 1
            ids.append(one.id)
            states.append(state)
            notes.append(note)
            next_at.append(when)
            report.states[one.id] = state

    await db.execute(RECORD_SQL, {"ids": ids, "states": states, "notes": notes, "next_at": next_at, "now": now})
    report.dead_tokens = await forget_dead_tokens(db, dead)
    await db.commit()
    return report
