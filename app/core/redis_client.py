"""
Redis connections (Phase 2). (From FlagKit, with text instead of bytes.)

WHAT REDIS HOLDS HERE: the live market, written by the ingester's leader.

    ct:market:quotes      HASH   coin id -> that coin's latest quote (JSON)
    ct:market:seq         STRING the sequence number of the latest batch
    ct:market:term        STRING the fencing token of the newest leader
    ct:market:heartbeat   STRING when the leader last wrote (epoch ms)
    ct:market:batches     PUB/SUB every batch of moved quotes, as it's written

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

_redis: Redis | None = None


def make_redis(timeout_seconds: float = 0.5, url: str | None = None) -> Redis:
    """A new client. redis-py's asyncio client keeps its own connection pool."""
    return Redis.from_url(
        url or settings.redis_url,
        decode_responses=True,
        socket_connect_timeout=timeout_seconds,
        socket_timeout=timeout_seconds,
    )


def get_redis() -> Redis:
    """The API process's shared client."""
    global _redis
    if _redis is None:
        _redis = make_redis()
    return _redis


async def close_redis() -> None:
    global _redis
    if _redis is not None:
        await _redis.aclose()
        _redis = None
