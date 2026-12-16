"""
Push delivery (Phase 7B): the notification row is the outbox
(app/models/alert.py); the worker claims, pushes and records
(app/services/push_delivery.py). Against the real test PostgreSQL, with a
fake FCM (tests/conftest.py's FakePushSender).
"""

import asyncio
import json
import uuid
from datetime import timedelta

import pytest
from sqlalchemy import select

from app.core.config import settings
from app.core.redis_client import ALERTS_CHANNEL
from app.ingester.announcer import PUSH_JOB, AlertAnnouncer
from app.models import Device, Notification
from app.services.push_delivery import claim_by_ids, claim_due, deliver
import app.worker as worker
from app.worker import push_alerts_job, sweep_pushes_job
from tests.conftest import FROZEN_NOW, TestSessionLocal, create_user
from tests.test_alerts import Rig, create


async def add_device(user_id: uuid.UUID, token: str, installation: uuid.UUID | None = None) -> None:
    async with TestSessionLocal() as session:
        session.add(
            Device(
                installation_id=installation or uuid.uuid4(), user_id=user_id, platform="ANDROID", push_token=token,
                created_at=FROZEN_NOW, updated_at=FROZEN_NOW, last_seen_at=FROZEN_NOW,
            )
        )
        await session.commit()


async def add_notification(user_id: uuid.UUID, title: str = "Bitcoin above $105", minutes_ago: float = 0) -> uuid.UUID:
    """A row as the firing statement writes it: PENDING, sweepable 5 s after it was made."""
    made = FROZEN_NOW - timedelta(minutes=minutes_ago)
    notification_id = uuid.uuid4()
    async with TestSessionLocal() as session:
        session.add(
            Notification(
                id=notification_id, user_id=user_id, alert_id=None, coin_id="bitcoin", kind="PRICE_ALERT",
                title=title, body="BTC is at $105.00 (+5.00% in 24 h).", data={"coinId": "bitcoin"},
                quoted_at=made, created_at=made, push_state="PENDING", push_attempts=0,
                push_next_at=made + timedelta(seconds=5),
            )
        )
        await session.commit()
    return notification_id


async def row(notification_id: uuid.UUID) -> Notification:
    async with TestSessionLocal() as session:
        return await session.get(Notification, notification_id)


async def push_by_job(ids: list[uuid.UUID], sender, now=FROZEN_NOW):
    async with TestSessionLocal() as session:
        claimed = await claim_by_ids(session, ids, now)
        return await deliver(session, sender, claimed)


async def sweep(sender, now):
    async with TestSessionLocal() as session:
        claimed, expired, given_up = await claim_due(session, now)
        report = await deliver(session, sender, claimed)
    return report, expired, given_up


def advance(frozen_clock, **delta) -> None:
    frozen_clock.instant = frozen_clock.instant + timedelta(**delta)


@pytest.fixture(autouse=True)
def worker_uses_the_test_database(monkeypatch):
    monkeypatch.setattr(worker, "SessionLocal", TestSessionLocal)


@pytest.fixture
async def rig(make_lock, market, redis):
    """A leader with an alert watcher (tests/test_alerts.py's Rig)."""
    lock = make_lock()
    await lock.acquire()
    return Rig(lock, redis)


@pytest.fixture
async def sara():
    return await create_user("sara@example.com")


# ------------------------------------------------------------------ delivering


async def test_one_alert_is_one_push_per_device_and_the_row_says_sent(sara, push_sender):
    await add_device(sara.id, "token-phone-aaaaaaaaaaaaaaaaaaaa")
    await add_device(sara.id, "token-tablet-bbbbbbbbbbbbbbbbbbb")
    notification_id = await add_notification(sara.id)

    report = await push_by_job([notification_id], push_sender)

    assert (report.notifications, report.pushes, report.sent) == (1, 2, 1)
    assert sorted(message.token for message in push_sender.sent) == ["token-phone-aaaaaaaaaaaaaaaaaaaa", "token-tablet-bbbbbbbbbbbbbbbbbbb"]
    message = push_sender.sent[0]
    assert (message.title, message.body) == ("Bitcoin above $105", "BTC is at $105.00 (+5.00% in 24 h).")
    assert message.data == {"type": "alert", "notificationId": str(notification_id), "coinId": "bitcoin"}
    assert message.collapse_key == f"alert-{notification_id}"  # no alert any more: the notification's own id
    assert (message.channel_id, message.ttl_seconds) == ("price_alerts", settings.push_ttl_seconds)
    stored = await row(notification_id)
    assert (stored.push_state, stored.push_attempts, stored.push_note) == ("SENT", 1, "2 of 2 devices")
    assert (stored.pushed_at, stored.push_next_at) == (FROZEN_NOW, None)


async def test_no_device_with_a_token_is_skipped(sara, push_sender):
    await add_device(sara.id, None)  # logged in, notifications off
    notification_id = await add_notification(sara.id)
    report = await push_by_job([notification_id], push_sender)
    assert (report.pushes, report.skipped, push_sender.calls) == (0, 1, 0)
    assert (await row(notification_id)).push_state == "SKIPPED"


async def test_several_alerts_for_one_person_are_one_summary_push(sara, push_sender):
    """A crash fires four of Sara's alerts in the same moment: her phone buzzes once."""
    omar = await create_user("omar@example.com")
    await add_device(sara.id, "token-sara-aaaaaaaaaaaaaaaaaaaaa")
    await add_device(omar.id, "token-omar-aaaaaaaaaaaaaaaaaaaaa")
    ids = []
    for index, title in enumerate(["Bitcoin below $40,000", "Ethereum below $2,000", "Solana down 10%", "XRP below $0.50"]):
        ids.append(await add_notification(sara.id, title, minutes_ago=(4 - index) / 600))  # 0.1 s apart, XRP newest
    omars = await add_notification(omar.id, "Bitcoin below $40,000")

    report = await push_by_job(ids + [omars], push_sender)

    by_token = {message.token: message for message in push_sender.sent}
    summary = by_token["token-sara-aaaaaaaaaaaaaaaaaaaaa"]
    assert summary.title == "4 price alerts"
    assert summary.body == "XRP below $0.50 · Solana down 10% · Ethereum below $2,000 and 1 more"
    assert summary.data == {"type": "alerts", "count": "4", "notificationId": str(ids[-1])}
    assert by_token["token-omar-aaaaaaaaaaaaaaaaaaaaa"].title == "Bitcoin below $40,000"  # his own, alone
    assert (report.pushes, report.sent) == (2, 5)
    for notification_id in ids:
        assert (await row(notification_id)).push_note == "1 of 1 devices, in a summary of 4"


async def test_a_dead_token_is_forgotten_and_the_other_device_still_gets_it(sara, push_sender, db):
    await add_device(sara.id, "token-uninstalled-aaaaaaaaaaaaaa")
    await add_device(sara.id, "token-alive-aaaaaaaaaaaaaaaaaaaa")
    push_sender.dead_tokens.add("token-uninstalled-aaaaaaaaaaaaaa")
    notification_id = await add_notification(sara.id)

    report = await push_by_job([notification_id], push_sender)

    assert (report.sent, report.dead_tokens) == (1, 1)
    assert (await row(notification_id)).push_note == "1 of 2 devices"
    tokens = set(await db.scalars(select(Device.push_token)))
    assert tokens == {None, "token-alive-aaaaaaaaaaaaaaaaaaaa"}  # the row stays, its token goes


async def test_only_dead_tokens_is_failed_not_retried(sara, push_sender):
    await add_device(sara.id, "token-uninstalled-aaaaaaaaaaaaaa")
    push_sender.dead_tokens.add("token-uninstalled-aaaaaaaaaaaaaa")
    notification_id = await add_notification(sara.id)
    await push_by_job([notification_id], push_sender)
    assert (await row(notification_id)).push_state == "FAILED"


async def test_a_temporary_failure_is_retried_later_then_given_up(sara, push_sender, frozen_clock, monkeypatch):
    monkeypatch.setattr(settings, "push_max_attempts", 3)
    await add_device(sara.id, "token-phone-aaaaaaaaaaaaaaaaaaaa")
    notification_id = await add_notification(sara.id)
    push_sender.temporarily_down = True

    await push_by_job([notification_id], push_sender)
    first = await row(notification_id)
    assert (first.push_state, first.push_attempts, first.push_next_at) == ("PENDING", 1, FROZEN_NOW + timedelta(seconds=2))
    assert (first.push_note, first.pushed_at) == ("UnavailableError", None)  # not pushed yet

    assert (await sweep(push_sender, frozen_clock.instant))[0].notifications == 0  # not due yet
    advance(frozen_clock, seconds=2)
    await sweep(push_sender, frozen_clock.instant)
    second = await row(notification_id)
    assert (second.push_state, second.push_attempts, second.push_next_at) == ("PENDING", 2, frozen_clock.instant + timedelta(seconds=4))

    advance(frozen_clock, seconds=4)
    await sweep(push_sender, frozen_clock.instant)
    assert ((await row(notification_id)).push_state, (await row(notification_id)).push_attempts) == ("FAILED", 3)
    assert push_sender.calls == 3


async def test_fcm_unreachable_retries_everything_and_then_delivers(sara, push_sender, frozen_clock):
    await add_device(sara.id, "token-phone-aaaaaaaaaaaaaaaaaaaa")
    notification_id = await add_notification(sara.id)
    push_sender.crash = True
    report = await push_by_job([notification_id], push_sender)
    assert report.retrying == 1
    push_sender.crash = False
    advance(frozen_clock, seconds=2)
    await sweep(push_sender, frozen_clock.instant)
    assert (await row(notification_id)).push_state == "SENT"


# ------------------------------------------------------------------ who takes a row


async def test_a_row_is_claimed_once_by_the_job_and_not_again_by_the_sweeper(sara, push_sender, frozen_clock):
    await add_device(sara.id, "token-phone-aaaaaaaaaaaaaaaaaaaa")
    notification_id = await add_notification(sara.id)
    async with TestSessionLocal() as session:
        first = await claim_by_ids(session, [notification_id], FROZEN_NOW)
        again = await claim_by_ids(session, [notification_id], FROZEN_NOW)
    assert (len(first), again) == (1, [])
    advance(frozen_clock, seconds=30)  # due for the sweeper, but the claim (60 s) holds
    assert (await sweep(push_sender, frozen_clock.instant))[0].notifications == 0


async def test_a_worker_that_died_mid_send_loses_its_claim_and_the_push_goes_again(sara, push_sender, frozen_clock):
    """At least once, shown once: the second push carries the same collapse key."""
    await add_device(sara.id, "token-phone-aaaaaaaaaaaaaaaaaaaa")
    notification_id = await add_notification(sara.id)
    async with TestSessionLocal() as session:
        await claim_by_ids(session, [notification_id], FROZEN_NOW)  # ...and the worker is killed here

    advance(frozen_clock, seconds=settings.push_lease_seconds + 1)
    report, _, _ = await sweep(push_sender, frozen_clock.instant)

    assert report.sent == 1
    stored = await row(notification_id)
    assert (stored.push_state, stored.push_attempts) == ("SENT", 2)
    assert push_sender.sent[0].collapse_key == f"alert-{notification_id}"


async def test_the_sweeper_takes_what_nobody_announced(sara, push_sender, frozen_clock):
    """The Redis message was lost: five seconds later the sweeper finds the row anyway."""
    await add_device(sara.id, "token-phone-aaaaaaaaaaaaaaaaaaaa")
    notification_id = await add_notification(sara.id)
    assert (await sweep(push_sender, frozen_clock.instant))[0].notifications == 0
    advance(frozen_clock, seconds=5)
    assert (await sweep(push_sender, frozen_clock.instant))[0].sent == 1
    assert (await row(notification_id)).push_state == "SENT"


async def test_a_notification_too_old_to_matter_is_expired_not_pushed(sara, push_sender):
    """Ten minutes late, "Bitcoin above $105" may be wrong: it's in the list, not on the lock screen."""
    await add_device(sara.id, "token-phone-aaaaaaaaaaaaaaaaaaaa")
    stale = await add_notification(sara.id, minutes_ago=11)
    fresh = await add_notification(sara.id, minutes_ago=1)

    assert (await push_by_job([stale], push_sender)).notifications == 0  # the job won't take it
    report, expired, _ = await sweep(push_sender, FROZEN_NOW)

    assert (expired, report.sent) == (1, 1)
    assert ((await row(stale)).push_state, (await row(stale)).push_note) == ("EXPIRED", "not pushed in time")
    assert (await row(fresh)).push_state == "SENT"
    assert [message.data["notificationId"] for message in push_sender.sent] == [str(fresh)]


async def test_two_sweepers_at_once_never_take_the_same_row(sara, push_sender):
    """FOR UPDATE SKIP LOCKED: two workers sweeping together split the rows."""
    ids = set()
    for _ in range(60):
        ids.add(await add_notification(sara.id, minutes_ago=0.5))

    async def one_sweeper():
        async with TestSessionLocal() as session:
            claimed, _, _ = await claim_due(session, FROZEN_NOW, limit=40)
            return [one.id for one in claimed]

    first, second = await asyncio.gather(one_sweeper(), one_sweeper())
    assert set(first).isdisjoint(second)
    assert set(first) | set(second) == ids
    assert len(first) <= 40 and len(second) <= 40  # how they split depends on timing; never over the limit


async def test_a_sweep_takes_at_most_its_limit_and_the_next_one_the_rest(sara, push_sender):
    """A backlog (after an outage) is worked off in bounded runs, not one huge transaction."""
    for _ in range(5):
        await add_notification(sara.id, minutes_ago=0.5)
    async with TestSessionLocal() as session:
        first, _, _ = await claim_due(session, FROZEN_NOW, limit=3)
        second, _, _ = await claim_due(session, FROZEN_NOW, limit=3)
    assert (len(first), len(second)) == (3, 2)


async def test_a_worker_that_died_on_its_last_attempt_is_given_up_not_tried_again(sara, push_sender, frozen_clock, monkeypatch):
    monkeypatch.setattr(settings, "push_max_attempts", 2)
    await add_device(sara.id, "token-phone-aaaaaaaaaaaaaaaaaaaa")
    notification_id = await add_notification(sara.id)
    push_sender.temporarily_down = True
    await push_by_job([notification_id], push_sender)  # attempt 1: retry in 2 s
    advance(frozen_clock, seconds=2)
    async with TestSessionLocal() as session:
        await claim_due(session, frozen_clock.instant)  # attempt 2 claimed... and the worker is killed

    advance(frozen_clock, seconds=settings.push_lease_seconds + 1)
    report, _, given_up = await sweep(push_sender, frozen_clock.instant)

    assert (given_up, report.notifications, push_sender.calls) == (1, 0, 1)
    stored = await row(notification_id)
    assert (stored.push_state, stored.push_attempts) == ("FAILED", 2)


async def test_a_late_worker_cannot_overwrite_what_the_sweeper_already_recorded(sara, push_sender, frozen_clock):
    """A worker paused past its lease (a long GC, a frozen VM) wakes up after the sweeper sent the push."""
    await add_device(sara.id, "token-phone-aaaaaaaaaaaaaaaaaaaa")
    notification_id = await add_notification(sara.id)
    async with TestSessionLocal() as session:
        slow = await claim_by_ids(session, [notification_id], FROZEN_NOW)
    advance(frozen_clock, seconds=settings.push_lease_seconds + 1)
    await sweep(push_sender, frozen_clock.instant)
    assert (await row(notification_id)).push_state == "SENT"

    push_sender.temporarily_down = True  # the slow worker's own push fails...
    async with TestSessionLocal() as session:
        await deliver(session, push_sender, slow)
    stored = await row(notification_id)
    assert (stored.push_state, stored.push_note) == ("SENT", "1 of 1 devices")  # ...and changes nothing


async def test_a_row_being_sent_is_not_expired_from_under_its_worker(sara, push_sender, frozen_clock):
    await add_device(sara.id, "token-phone-aaaaaaaaaaaaaaaaaaaa")
    notification_id = await add_notification(sara.id, minutes_ago=9.9)
    async with TestSessionLocal() as session:
        claimed = await claim_by_ids(session, [notification_id], FROZEN_NOW)  # just in time
    advance(frozen_clock, seconds=30)  # now 10.4 minutes old, its lease still running
    _, expired, _ = await sweep(push_sender, frozen_clock.instant)
    assert expired == 0
    async with TestSessionLocal() as session:
        await deliver(session, push_sender, claimed)
    assert (await row(notification_id)).push_state == "SENT"


# ------------------------------------------------------------------ from a price to a push


class RecordingQueue:
    """Stands in for arq's client: records the jobs the ingester queues."""

    def __init__(self):
        self.jobs = []

    async def enqueue_job(self, name, *args):
        self.jobs.append((name, args))


async def test_a_firing_is_announced_on_redis_and_its_queued_job_pushes_it(user_client, rig, redis, push_sender):
    """The whole path in one process: price -> flush (+ PENDING row) -> Redis -> the job -> FCM."""
    me = (await user_client.get("/v1/me")).json()
    await add_device(uuid.UUID(me["id"]), "token-phone-aaaaaaaaaaaaaaaaaaaa")
    created = await create(user_client, price="105")
    queue = RecordingQueue()
    rig.watcher.announcer = AlertAnnouncer(redis, queue)
    listener = redis.pubsub()
    await listener.subscribe(ALERTS_CHANNEL)
    await listener.get_message(timeout=1)  # the subscribe confirmation

    await rig.start()
    rig.price("bitcoin", "100")
    rig.price("bitcoin", "103")  # steps under 5 %: the bad-tick filter holds bigger jumps
    rig.price("bitcoin", "105.5")
    assert await rig.flush() == (1, 0)

    async with TestSessionLocal() as session:
        [notification] = list(await session.scalars(select(Notification)))
    assert (notification.push_state, notification.push_next_at) == ("PENDING", FROZEN_NOW + timedelta(seconds=5))

    # The stream's message: GET /me/notifications' shape, for Sara.
    message = await listener.get_message(ignore_subscribe_messages=True, timeout=2)
    await listener.aclose()
    [item] = json.loads(message["data"])["notifications"]
    assert item["userId"] == me["id"]
    assert item["notification"]["id"] == str(notification.id)
    assert item["notification"]["alertId"] == created["id"]
    assert item["notification"]["title"] == "Bitcoin above $105" and item["notification"]["readAt"] is None
    listed = (await user_client.get("/v1/me/notifications")).json()["notifications"]
    assert listed == [item["notification"]]

    # The worker's job, with the ids the ingester queued.
    [(name, (ids,))] = queue.jobs
    assert (name, ids) == (PUSH_JOB, [str(notification.id)])
    result = await push_alerts_job({"push": push_sender}, ids)
    assert result.startswith("1 notifications, 1 pushes: 1 sent")
    [push] = push_sender.sent
    assert push.data == {"type": "alert", "notificationId": str(notification.id), "coinId": "bitcoin", "alertId": created["id"]}
    assert push.collapse_key == f"alert-{created['id']}"
    assert (await row(notification.id)).push_state == "SENT"


async def test_with_redis_down_the_firing_still_happens_and_the_sweeper_pushes_it(user_client, rig, push_sender, frozen_clock):
    """The announcement is a hint: losing it costs a few seconds, never the push."""
    from app.core.redis_client import make_redis

    me = (await user_client.get("/v1/me")).json()
    await add_device(uuid.UUID(me["id"]), "token-phone-aaaaaaaaaaaaaaaaaaaa")
    await create(user_client, price="105")
    dead_redis = make_redis(timeout_seconds=0.2, url="redis://127.0.0.1:1/0")
    announcer = AlertAnnouncer(dead_redis, RecordingQueue())
    rig.watcher.announcer = announcer
    await rig.start()
    rig.price("bitcoin", "100")
    rig.price("bitcoin", "103")  # steps under 5 %: the bad-tick filter holds bigger jumps
    rig.price("bitcoin", "105.5")
    assert await rig.flush() == (1, 0)  # no exception: the leader keeps leading
    await dead_redis.aclose()
    assert (announcer.failures, announcer.published) == (1, 0)

    advance(frozen_clock, seconds=5)
    result = await sweep_pushes_job({"push": push_sender})
    assert result.startswith("1 notifications, 1 pushes: 1 sent")
