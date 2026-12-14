"""
Who leads (app/ingester/leader.py): a PostgreSQL advisory lock, a blocked
standby, terms, and what happens when the leader dies. Real PostgreSQL.
"""

import asyncio
import time

import pytest
from sqlalchemy import text

from app.ingester.leader import LeadershipLost
from tests.conftest import kill_backend_of, test_engine


async def started_waiting(lock) -> asyncio.Task:
    task = asyncio.create_task(lock.acquire())
    await asyncio.sleep(0.15)  # long enough to be blocked inside PostgreSQL
    return task


async def test_one_leads_the_other_waits(make_lock):
    first = make_lock()
    second = make_lock()
    term = await first.acquire()
    waiting = await started_waiting(second)
    assert not waiting.done()
    assert first.is_leader and not second.is_leader
    await first.check()  # the watchdog finds the lock
    waiting.cancel()
    await asyncio.gather(waiting, return_exceptions=True)
    assert term >= 1


async def test_a_graceful_release_hands_over_at_once_with_a_higher_term(make_lock):
    first = make_lock()
    second = make_lock()
    first_term = await first.acquire()
    waiting = await started_waiting(second)
    released_at = time.perf_counter()
    await first.release()
    second_term = await asyncio.wait_for(waiting, 2)
    handover = time.perf_counter() - released_at
    assert second_term > first_term
    assert handover < 0.1  # woken by PostgreSQL, not polled
    assert not first.is_leader


async def test_when_the_leader_dies_the_standby_takes_over_and_the_old_one_finds_out(make_lock):
    first = make_lock()
    second = make_lock()
    first_term = await first.acquire()
    waiting = await started_waiting(second)
    killed_at = time.perf_counter()
    await kill_backend_of(first)
    second_term = await asyncio.wait_for(waiting, 2)
    assert time.perf_counter() - killed_at < 0.1
    assert second_term > first_term
    with pytest.raises(LeadershipLost):
        await first.check()


async def test_the_standby_waits_in_slices_and_still_takes_over(make_lock):
    """wait_seconds=0.05: the standby's lock_timeout runs out many times while the leader holds on."""
    first = make_lock()
    second = make_lock(wait_seconds=0.05)
    await first.acquire()
    waiting = await started_waiting(second)
    await asyncio.sleep(0.4)  # ~8 slices
    assert not waiting.done()
    await first.release()
    await asyncio.wait_for(waiting, 1)
    assert second.is_leader


async def test_a_standby_whose_connection_dies_reconnects_and_keeps_waiting(make_lock):
    first = make_lock()
    second = make_lock(wait_seconds=0.1)
    await first.acquire()
    waiting = await started_waiting(second)
    # Kill the STANDBY's backend: the ingester connection that is waiting on a lock.
    async with test_engine.begin() as connection:
        await connection.execute(
            text(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                "WHERE application_name = 'cryptotracker-ingester' AND wait_event_type = 'Lock'"
            )
        )
    await asyncio.sleep(1.3)  # RECONNECT_DELAY_SECONDS, then it waits again
    assert not waiting.done()
    await first.release()
    await asyncio.wait_for(waiting, 2)
    assert second.is_leader


async def test_after_stepping_down_writes_are_refused(make_lock):
    lock = make_lock()
    await lock.acquire()
    await lock.execute(text("SELECT 1"))
    await lock.release()
    with pytest.raises(LeadershipLost):
        await lock.execute(text("SELECT 1"))
    with pytest.raises(LeadershipLost):
        await lock.check()


async def test_the_watchdog_checks_the_lock_itself_not_just_the_connection(make_lock):
    """A live connection that no longer holds the lock is NOT a leader (pg_locks says so)."""
    lock = make_lock()
    await lock.acquire()
    await lock.execute(text("SELECT pg_advisory_unlock_all()"))  # the connection stays up
    with pytest.raises(LeadershipLost):
        await lock.check()


async def test_an_interrupted_statement_counts_as_lost_leadership(make_lock):
    """
    What the watchdog's timeout does: cancel a statement mid-flight. SQLAlchemy
    then refuses the connection (PendingRollbackError, not a DBAPIError), and
    a connection we can't use is a lock we can't prove we hold.
    """
    lock = make_lock()
    await lock.acquire()
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(lock.execute(text("SELECT pg_sleep(1)")), 0.1)
    with pytest.raises(LeadershipLost):
        await lock.execute(text("SELECT 1"))
