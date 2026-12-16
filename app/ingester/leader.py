"""
WHO LEADS? One PostgreSQL advisory lock decides.

    ingester A:  pg_advisory_lock(K)  -> granted   -> LEADER (term 7)
    ingester B:  pg_advisory_lock(K)  -> waits ... (inside PostgreSQL)
    A dies       (kill -9, crash, lost network: its connection ends)
                 PostgreSQL releases A's lock and WAKES B at once
    ingester B:  -> granted -> LEADER (term 8)

WHY ONE LEADER
The market must have ONE writer: two ingesters running two random walks (or,
from Phase 3, two exchange connections) would send phones two different
prices for the same coin, alternating. The apps had the same rule: one
PriceTicker singleton. Running a second ingester is still worth it, as a
STANDBY that takes over in milliseconds instead of waiting for someone to
restart the first.

WHY AN ADVISORY LOCK (and not a row, or Redis)
  - It belongs to a CONNECTION ("session-level"). When the leader dies in any
    way, its connection ends and PostgreSQL releases the lock by itself.
    No expiry to tune, no "is it dead or just slow?" guess on our side.
  - The standby WAITS inside PostgreSQL (a blocking pg_advisory_lock), so
    there is no polling interval: PostgreSQL wakes it the moment the lock
    is free (measured: a few milliseconds, docs/PHASE_2_SUMMARY.md).
  - We already run PostgreSQL. (A Redis lock would need an expiry and
    renewals: exactly the guessing a session lock avoids.)
Advisory locks are per DATABASE: the tests' ingesters (test database) never
compete with the dev server's.

THE STANDBY WAITS IN SLICES
`SET lock_timeout` makes the blocked call give up after lock_wait_seconds;
the standby then simply waits again. Each slice proves its own connection
still works (a standby stuck on a dead connection would never take over).
Takeover is still immediate: the waiter is woken, not polled.

DETECTING A DEAD LEADER: keepalives
A crashed process closes its socket and PostgreSQL notices at once. A
machine that vanishes (power, network) doesn't: PostgreSQL only notices when
TCP keepalives go unanswered. tcp_keepalives_idle/interval/count below make
that ~20 s instead of the operating system's default of 2 hours.

THE TERM: a fencing token
Each new leader takes the next number of ingester_term_seq and sends it with
every Redis write (app/market/snapshot.py explains why).

ONE CONNECTION, MANY USERS
The leader's connection holds the lock AND does the leader's PostgreSQL
writes (app/ingester/quote_store.py): if the lock is gone, so is the
connection, and the writes fail instead of landing as a non-leader. Two
coroutines must not use one connection at once (asyncpg refuses: "another
operation is in progress"), so every use goes through `self._in_use`.
AUTOCOMMIT: each statement is its own transaction, so the leader is never
"idle in transaction" (which would hold back VACUUM for hours).
"""

import asyncio
import logging

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine
from sqlalchemy.pool import NullPool

logger = logging.getLogger(__name__)

# Any fixed 64-bit number, the same in every ingester. Ours spells the port
# (8016) and "1" (the first lock of this project).
INGESTER_LOCK_KEY = 80_160_001

LOCK_NOT_AVAILABLE = "55P03"  # PostgreSQL's SQLSTATE when lock_timeout runs out
RECONNECT_DELAY_SECONDS = 1.0
CHECK_TIMEOUT_SECONDS = 2.0

# Is the lock really still ours? pg_locks shows a bigint advisory key as two
# 32-bit halves (classid = high, objid = low) with objsubid = 1.
HOLDS_LOCK_SQL = text(
    """
    SELECT EXISTS (
        SELECT 1 FROM pg_locks
        WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND granted
          AND classid = (CAST(:key AS bigint) >> 32)::oid
          AND objid = (CAST(:key AS bigint) & 4294967295)::oid
          AND objsubid = 1
    )
    """
)


class LeadershipLost(Exception):
    """The lock (or its connection) is gone: stop writing, go back to standby."""


def sqlstate_of(error: DBAPIError) -> str | None:
    """asyncpg's SQLSTATE code, kept as the cause of SQLAlchemy's wrapper (see app/core/db_errors.py)."""
    driver_error = getattr(error.orig, "__cause__", None)
    return getattr(driver_error, "sqlstate", None)


class LeaderLock:
    @property
    def sql_engine(self):
        """The engine behind the leader's connection (Phase 8: tracing instruments it)."""
        return self._engine.sync_engine

    def __init__(self, database_url: str, wait_seconds: float, key: int = INGESTER_LOCK_KEY):
        self.key = key
        self.wait_seconds = wait_seconds
        self.term: int | None = None
        self._connection: AsyncConnection | None = None
        self._in_use = asyncio.Lock()
        # NullPool: no pool, one real connection per connect(). This
        # connection's LIFE is the leadership: we never hand it back to a pool.
        self._engine = create_async_engine(
            database_url,
            poolclass=NullPool,
            isolation_level="AUTOCOMMIT",
            connect_args={
                "server_settings": {
                    "timezone": "UTC",
                    "application_name": "cryptotracker-ingester",  # visible in pg_stat_activity
                    "tcp_keepalives_idle": "10",
                    "tcp_keepalives_interval": "5",
                    "tcp_keepalives_count": "3",
                }
            },
        )

    @property
    def is_leader(self) -> bool:
        return self.term is not None

    async def acquire(self) -> int:
        """
        Wait (as long as it takes) until this process leads; return its term.
        Cancel the task to stop waiting.
        """
        while True:
            try:
                if self._connection is None:
                    self._connection = await self._engine.connect()
                    timeout_ms = int(self.wait_seconds * 1000)
                    await self._connection.execute(text(f"SET lock_timeout = '{timeout_ms}ms'"))
                    logger.info("Standby: waiting for the ingester lock.")
                await self._connection.execute(text("SELECT pg_advisory_lock(:key)"), {"key": self.key})
                result = await self._connection.execute(text("SELECT nextval('ingester_term_seq')"))
                self.term = int(result.scalar_one())
                return self.term
            except DBAPIError as error:
                if sqlstate_of(error) == LOCK_NOT_AVAILABLE:
                    continue  # another ingester leads; our connection is fine: wait again
                logger.warning("Standby: lost the database connection (%s); reconnecting.", type(error.orig).__name__)
                await self._drop_connection()
                await asyncio.sleep(RECONNECT_DELAY_SECONDS)
            except OSError as error:  # PostgreSQL not reachable at all
                logger.warning("Standby: cannot reach PostgreSQL (%s); retrying.", type(error).__name__)
                await self._drop_connection()
                await asyncio.sleep(RECONNECT_DELAY_SECONDS)

    async def check(self) -> None:
        """
        The leader's watchdog: is the lock still held by our connection?
        Raises LeadershipLost when it isn't, or when the connection doesn't
        answer within CHECK_TIMEOUT_SECONDS.
        """
        try:
            held = await asyncio.wait_for(self.scalar(HOLDS_LOCK_SQL, {"key": self.key}), CHECK_TIMEOUT_SECONDS)
        except LeadershipLost:
            raise
        except Exception as error:  # noqa: BLE001 - any failure means we can't prove we lead
            raise LeadershipLost(f"lock check failed: {type(error).__name__}") from error
        if not held:
            raise LeadershipLost("the lock is no longer held by this connection")

    async def execute(self, statement, parameters=None) -> None:
        """Run a statement on the leader's connection (the persistence writes)."""
        if self._connection is None or self.term is None:
            raise LeadershipLost("not the leader")
        async with self._in_use:
            try:
                await self._connection.execute(statement, parameters)
            except SQLAlchemyError as error:
                # DBAPIError: the database refused or the connection broke.
                # Anything else (PendingRollbackError after an interrupted
                # statement, ...): the connection can't be trusted either.
                raise LeadershipLost(f"write failed: {type(error).__name__}") from error

    async def fetch_all(self, statement, parameters=None) -> list:
        if self._connection is None:
            raise LeadershipLost("not connected")
        async with self._in_use:
            try:
                result = await self._connection.execute(statement, parameters)
                return list(result.all())
            except SQLAlchemyError as error:
                raise LeadershipLost(f"read failed: {type(error).__name__}") from error

    async def scalar(self, statement, parameters=None):
        rows = await self.fetch_all(statement, parameters)
        return rows[0][0]

    async def release(self) -> None:
        """
        Step down: unlock, then close the connection. The standby is woken by
        the unlock. Closing alone would also release the lock; unlocking
        first makes a graceful handover not depend on how fast the close is.
        """
        self.term = None
        if self._connection is not None:
            try:
                async with self._in_use:
                    await asyncio.wait_for(
                        self._connection.execute(text("SELECT pg_advisory_unlock_all()")), CHECK_TIMEOUT_SECONDS
                    )
            except Exception:  # noqa: BLE001 - the connection may already be dead: closing it releases the lock anyway
                pass
        await self._drop_connection()

    async def close(self) -> None:
        await self.release()
        await self._engine.dispose()

    async def _drop_connection(self) -> None:
        self.term = None
        connection = self._connection
        self._connection = None
        if connection is not None:
            try:
                await connection.close()
            except Exception:  # noqa: BLE001 - already broken; nothing to clean up
                pass
