"""
Redis connections (Phase 2). (From FlagKit, with text instead of bytes.)

WHAT REDIS HOLDS HERE: the live market, written by the ingester's leader.

    ct:market:quotes      HASH   coin id -> that coin's latest quote (JSON)
    ct:market:seq         STRING the sequence number of the latest batch
    ct:market:term        STRING the fencing token of the newest leader
    ct:market:heartbeat   STRING when the leader last wrote (epoch ms)
    ct:market:batches     PUB/SUB every batch of moved quotes, as it's written
    ct:alerts:fired       PUB/SUB the notifications a flush just wrote (Phase 7B:
                          the API's streams relay them to signed-in phones)
    arq:*                 the worker's queue (Phase 3; Phase 7B's push jobs too)

(app/market/snapshot.py explains each one.)

REDIS IS NOT THE TRUTH. PostgreSQL's quotes_latest is the durable copy,
written every few seconds. If Redis is down, the API serves those prices
(a few seconds older) and phones keep working; the timeouts are short, so a
request never waits long for a Redis that isn't answering.

decode_responses=True: everything we store is JSON TEXT (FlagKit stored gzip
bytes and needed bytes; we don't).

Two kinds of client:
  get_redis()       the API's: one per process, created on first use, 0.5 s
                    timeouts (a request must not hang on Redis)
  make_redis(...)   a separate client with its own timeouts, for the
                    ingester and for the pub/sub listeners of Phase 4
"""

from redis.asyncio import Redis

from app.core.config import settings

# Phase 7B: the ingester publishes the notifications it just wrote; every API
# process's stream hub listens (app/ingester/announcer.py, app/stream/hub.py).
ALERTS_CHANNEL = "ct:alerts:fired"

_redis: Redis | None = None


def make_redis(timeout_seconds: float = 0.5, url: str | None = None, decode: bool = True) -> Redis:
    """A new client. redis-py's asyncio client keeps its own connection pool."""
    return Redis.from_url(
        url or settings.redis_url,
        decode_responses=decode,
        socket_connect_timeout=timeout_seconds,
        socket_timeout=timeout_seconds,
    )


def get_redis() -> Redis:
    """The API process's shared client."""
    global _redis
    if _redis is None:
        _redis = make_redis()
    return _redis


_redis_bytes: Redis | None = None


def get_redis_bytes() -> Redis:
    """
    The API process's client for BINARY values (Phase 5: the charts' gzip
    bytes). The shared client decodes every reply as UTF-8 text, which a
    gzip body isn't.
    """
    global _redis_bytes
    if _redis_bytes is None:
        _redis_bytes = make_redis(decode=False)
    return _redis_bytes


async def close_redis() -> None:
    global _redis, _redis_bytes
    if _redis is not None:
        await _redis.aclose()
        _redis = None
    if _redis_bytes is not None:
        await _redis_bytes.aclose()
        _redis_bytes = None
