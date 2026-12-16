"""
TELLING THE OTHERS THAT ALERTS FIRED (Phase 7B).

After a flush has committed its notifications (app/ingester/alert_store.py),
the watcher hands them to the announcer, which tells two listeners through
Redis, both in one round trip each:

    PUBLISH ct:alerts:fired {"notifications": [{"userId": ..., "notification": {...}}]}
        -> every API process's stream hub: phones signed in on the stream get
           {"type": "alert", ...} at once (app/stream/hub.py)
    arq enqueue push_alerts_job([notification ids])
        -> a worker pushes them through FCM (app/services/push_delivery.py)

BOTH ARE HINTS, NOT THE TRUTH. The notification rows are already committed
with push_state = 'PENDING'. If Redis is down or the message is lost:
  - the push: the worker's sweeper finds PENDING rows every 10 s, a few
    seconds late but never lost (the outbox pattern);
  - the stream: a phone that missed the message sees the notification in the
    list (GET /me/notifications), which the app reloads when it reconnects.
So a Redis failure here is logged and counted, never raised: the leader
mustn't step down, or stop flushing, because Redis blinked.

WHY THE MESSAGE CARRIES THE WHOLE NOTIFICATION
Every API process would otherwise read it back from PostgreSQL: N processes
× every firing. The JSON is built ONCE here, with the API's own schema
(NotificationResponse), so the stream's notification is byte-for-byte the
one GET /me/notifications returns, and the apps decode both with one DTO.
"""

import asyncio
import json
import logging
import uuid
from dataclasses import dataclass
from datetime import datetime

from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.core.redis_client import ALERTS_CHANNEL
from app.core.tracing import trace_context
from app.models.alert import NOTIFICATION_ALERT
from app.schemas.alerts import NotificationResponse

logger = logging.getLogger(__name__)

PUSH_JOB = "push_alerts_job"
# A flush waits at most this long for Redis; then it gives up on the hints.
ANNOUNCE_TIMEOUT_SECONDS = 1.0


@dataclass(frozen=True)
class FiredNotification:
    """A notification the flush just committed: what the stream and the worker need."""

    id: uuid.UUID
    user_id: uuid.UUID
    alert_id: uuid.UUID
    coin_id: str
    title: str
    body: str
    data: dict
    quoted_at: datetime
    created_at: datetime


def notification_json(fired: FiredNotification) -> dict:
    """Exactly GET /me/notifications' shape (camelCase, money as text, Z times)."""
    response = NotificationResponse(
        id=fired.id,
        kind=NOTIFICATION_ALERT,
        alert_id=fired.alert_id,
        coin_id=fired.coin_id,
        title=fired.title,
        body=fired.body,
        data=fired.data,
        quoted_at=fired.quoted_at,
        created_at=fired.created_at,
        read_at=None,
    )
    return response.model_dump(mode="json", by_alias=True)


class AlertAnnouncer:
    def __init__(self, redis: Redis, queue: Redis | None):
        # `redis`: the ingester's text client (publish). `queue`: an ArqRedis
        # (arq pickles its jobs: a client WITHOUT decode_responses). None in
        # tests that only look at the channel.
        self.redis = redis
        self.queue = queue
        self.published = 0
        self.queued = 0
        self.failures = 0
        self._failing = False

    async def announce(self, fired: list[FiredNotification]) -> None:
        if len(fired) == 0:
            return
        items = []
        ids = []
        for one in fired:
            items.append({"userId": str(one.user_id), "notification": notification_json(one)})
            ids.append(str(one.id))
        message = json.dumps({"notifications": items}, separators=(",", ":"), ensure_ascii=False)
        try:
            async with asyncio.timeout(ANNOUNCE_TIMEOUT_SECONDS):
                await self.redis.publish(ALERTS_CHANNEL, message)
                self.published = self.published + len(items)
                if self.queue is not None:
                    # Phase 8: the trace travels with the job (only when tracing is on).
                    context = trace_context()
                    if context:
                        await self.queue.enqueue_job(PUSH_JOB, ids, trace_context=context)
                    else:
                        await self.queue.enqueue_job(PUSH_JOB, ids)
                    self.queued = self.queued + len(ids)
        except (RedisError, OSError, TimeoutError) as error:
            self.failures = self.failures + 1
            if not self._failing:
                logger.warning(
                    "Couldn't announce %d notification(s) (%s): the worker's sweeper will push them.",
                    len(items), type(error).__name__,
                )
                self._failing = True
            return
        if self._failing:
            logger.info("Announcing alerts through Redis again.")
            self._failing = False
