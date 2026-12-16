"""
Password hashing, login tokens (JWT) and refresh tokens.

Carried over from FlagKit (TrackLite, RoamReady, Momentum, Evently and SpendWise before it). Read
SpendWise's version for the full explanation of Argon2, JWTs and refresh
tokens, and Evently's PHASE_2_SUMMARY for the measurements below.

CPU WORK MUST LEAVE THE EVENT LOOP (the Phase 2 async lesson)
-------------------------------------------------------------
Argon2 is slow ON PURPOSE: ~40 ms to hash, ~26 ms to verify on this Mac
(measured). That's what makes stolen hashes expensive to crack. But it's
CPU work, not waiting: there's nothing to `await`. If an `async def` login
called it directly, the event loop's only thread would be busy for 26 ms,
and EVERY other request on the server would stand still meanwhile. 20 people
logging in at once = ~0.5 s of a frozen server. That's /lab/async-blocking
again, caused by real work instead of time.sleep.

So the public functions here are `async def` and hand the work to a thread:

    await asyncio.to_thread(password_hasher.hash, password)

The loop stays free while a worker thread hashes. That only helps because
argon2's C code RELEASES THE GIL while it computes: Python threads can't run
Python code in parallel, but they can run C code that lets go of the GIL.
Evently's lab measured it (/lab/hash-blocking vs /lab/hash-to-thread).

Callers can't forget: there is no sync `hash_password` to call by mistake.
(Kotlin: like making the function `suspend` with withContext(Dispatchers.Default)
inside, so every caller automatically gets the right thread.)

JWTs and SHA-256 stay plain `def`: microseconds of work, never worth a thread hop.
"""

import asyncio
import hashlib
import secrets
import uuid
from datetime import UTC, datetime, timedelta

import jwt
from pwdlib import PasswordHash
from pwdlib.exceptions import UnknownHashError

from app.core.config import settings

# Recommended settings (Argon2id).
password_hasher = PasswordHash.recommended()

# A real hash of a random password. Used when a login email doesn't exist, so
# the response takes as long as a wrong password would (no user enumeration).
# Computed once at import (startup), before the loop serves anyone.
DUMMY_PASSWORD_HASH = password_hasher.hash("dummy-password-for-timing-only")

TOKEN_TYPE_ACCESS = "access"


class InvalidTokenError(Exception):
    """The token is missing, malformed, tampered with, or expired."""


# ---------------------------------------------------------------- passwords


def _verify_sync(plain_password: str, hashed_password: str) -> bool:
    """The blocking part. Runs in a worker thread, never on the loop."""
    try:
        return password_hasher.verify(plain_password, hashed_password)
    except UnknownHashError:
        # Not a recognisable hash (e.g. a placeholder): never matches.
        return False


# HOW MANY HASHES MAY RUN AT ONCE (found by measuring, see PHASE_2_SUMMARY.md)
# -----------------------------------------------------------------------
# (Evently Phase 2) to_thread alone wasn't enough under load. With 100 logins at once, asyncio's
# 15 worker threads all hashed together, and each Argon2 hash uses 4 lanes
# (parallelism=4), so ~60 busy threads fought over 11 CPU cores. The event
# loop's thread got too little CPU, and an unrelated GET /health took up to
# 1.26 s. Not frozen, but slow.
#
# A Semaphore lets only N hashes run at the same time; the other logins WAIT
# for a slot (cheaply, as suspended coroutines). The CPU stays available for
# the event loop, and the total time for 100 logins hardly changes: the CPU
# was already the limit.
#
# Kotlin: kotlinx.coroutines.sync.Semaphore(2).withPermit { ... }.
_hashing_slots = asyncio.Semaphore(settings.password_hash_concurrency)


async def _run_hashing(function, *arguments):
    """Wait for a free slot, then run the blocking Argon2 call in a worker thread."""
    async with _hashing_slots:
        return await asyncio.to_thread(function, *arguments)


async def hash_password(plain_password: str) -> str:
    """~25-40 ms of CPU in a worker thread; the event loop keeps serving others."""
    return await _run_hashing(password_hasher.hash, plain_password)


async def verify_password(plain_password: str, hashed_password: str) -> bool:
    """~25 ms of CPU in a worker thread."""
    return await _run_hashing(_verify_sync, plain_password, hashed_password)


async def waste_time_like_a_password_check(plain_password: str) -> None:
    """
    One real (slow) check against a dummy hash, result ignored. "Unknown
    email" then takes as long as "wrong password", so response times don't
    reveal which emails have accounts.
    """
    await _run_hashing(_verify_sync, plain_password, DUMMY_PASSWORD_HASH)


# ------------------------------------------------------------------- tokens


def create_access_token(user_id: uuid.UUID, expires_in: timedelta | None = None) -> str:
    """
    A signed token that says "this request is from user <user_id>".

    Only the user id is inside. get_current_user() loads the user from the
    database on every request, so disabling an account takes effect on the
    very next request, not when the token expires.
    """
    if expires_in is None:
        expires_in = timedelta(minutes=settings.access_token_expire_minutes)

    now = datetime.now(UTC)
    payload = {
        "sub": str(user_id),
        "type": TOKEN_TYPE_ACCESS,
        "iat": now,
        "exp": now + expires_in,
    }
    return jwt.encode(payload, settings.jwt_secret_key, algorithm=settings.jwt_algorithm)


def decode_access_token(token: str) -> uuid.UUID:
    """Verify the signature and expiry, return the user id. Raises InvalidTokenError."""
    user_id, _ = decode_access_token_with_expiry(token)
    return user_id


def decode_access_token_with_expiry(token: str) -> tuple[uuid.UUID, int]:
    """
    The same checks, and also WHEN the token expires (seconds since 1970).
    Phase 7B: the stream keeps a socket signed in only until then.
    """
    try:
        payload = jwt.decode(
            token,
            settings.jwt_secret_key,
            # Always list the allowed algorithms (never accept {"alg": "none"}).
            algorithms=[settings.jwt_algorithm],
            options={"require": ["sub", "exp", "iat"]},
        )
    except jwt.PyJWTError as error:
        raise InvalidTokenError(str(error)) from error

    if payload.get("type") != TOKEN_TYPE_ACCESS:
        raise InvalidTokenError("Not an access token.")

    try:
        return uuid.UUID(payload["sub"]), int(payload["exp"])
    except ValueError as error:
        raise InvalidTokenError("Token subject is not a valid user id.") from error


# ----------------------------------------------------------- refresh tokens


def new_refresh_token() -> str:
    """48 random bytes from the OS's secure generator -> ~64 URL-safe characters."""
    return secrets.token_urlsafe(48)


def hash_refresh_token(token: str) -> str:
    """
    SHA-256 of the token (64 hex characters); only this is stored.
    Fast on purpose: the token is 384 random bits, so nobody can guess it,
    and each refresh finds its row with one indexed lookup. Microseconds of
    work, so it can run on the event loop.
    """
    return hashlib.sha256(token.encode("utf-8")).hexdigest()
