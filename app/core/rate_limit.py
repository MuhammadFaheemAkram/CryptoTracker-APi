"""
RATE LIMITING for sign-up and login (from Evently Phase 7, via FlagKit):
"at most N requests per minute". (The market routes have no limiter: they are
public, cacheable and cheap; Phase 8 measures what they can take.)

    login     20 / minute per IP address     slows a bot trying many accounts
               5 / minute per email          slows password guessing on ONE account
    register  10 / minute per IP address     slows a script creating spam accounts

Over the limit -> 429 RATE_LIMITED with `Retry-After: <seconds>` (when the
window ends). OkHttp/URLSession clients can read it and wait.

HOW: A FIXED WINDOW COUNTER, ONE ATOMIC STATEMENT

    INSERT INTO rate_limit_counters (key, window_start, count) VALUES ('login:email:ali@x.com', '10:15:00', 1)
    ON CONFLICT (key, window_start) DO UPDATE SET count = rate_limit_counters.count + 1
    RETURNING count

The +1 happens IN the database, so 50 simultaneous requests can't all read
"4" and all get through. The table is shared by every Uvicorn worker process
(a Python dict wouldn't be).

THE TRAP: COMMIT THE COUNT FIRST
A failed login raises 401, and the request's transaction ROLLS BACK. If the
counter lived in that transaction, every failed attempt would un-count itself,
and password guessing would be unlimited. So hit() COMMITS the count
immediately, before the login is even checked.

THE CLOCK: the window comes from clock.utc_now(), which the tests freeze
(Evently's tests once failed 1 run in 8 at the turn of a minute).

BEHIND A PROXY: request.client.host is the proxy's address, not the phone's.
Run Uvicorn with --proxy-headers --forwarded-allow-ips=<the proxy's IP>.
"""

import random
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from sqlalchemy import delete
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core import clock
from app.core.config import settings
from app.core.exceptions import RateLimitedError
from app.models import RateLimitCounter


@dataclass(frozen=True)
class Limit:
    name: str
    max_requests: int
    window_seconds: int = 60


def login_limits() -> tuple[Limit, Limit]:
    return (
        Limit("login:ip", settings.login_limit_per_ip_per_minute),
        Limit("login:email", settings.login_limit_per_email_per_minute),
    )


def register_limit() -> Limit:
    return Limit("register:ip", settings.register_limit_per_ip_per_minute)


def window_start_of(now: datetime, window_seconds: int) -> datetime:
    """10:15:42 with a 60 s window -> 10:15:00. Every request in that minute shares a row."""
    epoch_seconds = int(now.timestamp())
    start = epoch_seconds - (epoch_seconds % window_seconds)
    return datetime.fromtimestamp(start, UTC)


class RateLimiter:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def hit(self, limit: Limit, identity: str) -> None:
        """
        Count one request for `identity` (an IP address or an email). Commits at once
        (see the trap above). Raises RateLimitedError when over the limit.
        """
        if not settings.rate_limit_enabled:
            return
        now = clock.utc_now()
        window_start = window_start_of(now, limit.window_seconds)
        statement = (
            insert(RateLimitCounter)
            .values(key=f"{limit.name}:{identity}", window_start=window_start, count=1)
            .on_conflict_do_update(
                index_elements=["key", "window_start"],
                set_={"count": RateLimitCounter.count + 1},
            )
            .returning(RateLimitCounter.count)
        )
        count = await self.db.scalar(statement)

        # Housekeeping without a scheduler: about 1 request in 100 also deletes
        # windows older than an hour.
        if random.random() < 0.01:
            await self.db.execute(
                delete(RateLimitCounter).where(RateLimitCounter.window_start < now - timedelta(hours=1))
            )
        await self.db.commit()  # the count survives even if the request then fails

        if count > limit.max_requests:
            window_end = window_start + timedelta(seconds=limit.window_seconds)
            retry_after = max(1, int((window_end - now).total_seconds()) + 1)
            raise RateLimitedError("Too many attempts. Please wait a moment and try again.", retry_after)
