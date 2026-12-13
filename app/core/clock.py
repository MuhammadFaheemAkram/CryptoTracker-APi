"""
THE CLOCK: the only place the server asks "what time is it?" (from Momentum, via FlagKit).

Session expiry, rate-limit windows, when a seed price was quoted and (from
Phase 2) every tick, candle and alert depend on the current moment. Tests must be
able to pin it, so nothing calls datetime.now() directly: everything calls
clock.utc_now(), and the tests replace it (the autouse `frozen_clock` fixture
in tests/conftest.py).

ONE EXCEPTION: the JWT's own `iat`/`exp` (app/core/security.py) use the real
time, because PyJWT checks `exp` against the real time too.

USE IT AS A MODULE ATTRIBUTE, so a monkeypatch reaches every caller:

    from app.core import clock
    clock.utc_now()             # good: looks the function up at call time

    from app.core.clock import utc_now
    utc_now()                   # bad: keeps the ORIGINAL function, the test can't replace it

Android analogy: an injected `Clock` (java.time.Clock) instead of
System.currentTimeMillis(), so tests can pin the time.
"""

from datetime import UTC, datetime


def utc_now() -> datetime:
    """The current moment, as an AWARE datetime in UTC (never a naive one)."""
    return datetime.now(UTC)
