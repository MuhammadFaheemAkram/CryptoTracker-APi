"""
A TOKEN BUCKET IN REDIS, shared by every process that calls one upstream.

CoinGecko's limit is per API key (or per IP without one), not per process:
the worker (catalogue, every 5 min) and the ingester (prices, every 60 s)
spend the SAME budget. A bucket in each process's memory would let each
spend it all. So the bucket lives in Redis, and one Lua script takes a token
atomically:

    capacity C tokens; refilled at C per minute
    take():  a token available?  -> spend it, return 0 (go ahead)
             none                -> return how many seconds until there is one

BLOCKED UNTIL (429)
When the upstream says 429 Too Many Requests, every process must back off,
not only the one that was refused. block(seconds) sets a shared
"blocked until" time that take() checks first.

The script reads Redis's own clock (TIME), so processes on machines with
slightly different clocks still share one consistent bucket.

FAILS OPEN
If Redis is down, take() says "go ahead". Our schedule is ~1.2 calls a
minute against a budget of 10: the bucket guards against a bug or a retry
loop, it isn't what keeps us under the limit day to day, and it must never
be the reason the market stops.
"""

import logging

from redis.asyncio import Redis
from redis.exceptions import RedisError

logger = logging.getLogger(__name__)

TAKE_SCRIPT = """
-- KEYS[1] the bucket (hash: tokens, at_ms)   KEYS[2] blocked-until (ms)
-- ARGV[1] capacity
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local capacity = tonumber(ARGV[1])
local per_ms = capacity / 60000

local blocked = tonumber(redis.call('GET', KEYS[2]) or '0')
if blocked > now then
  return blocked - now
end

local tokens = tonumber(redis.call('HGET', KEYS[1], 'tokens') or ARGV[1])
local at = tonumber(redis.call('HGET', KEYS[1], 'at_ms') or now)
tokens = math.min(capacity, tokens + (now - at) * per_ms)

local wait = 0
if tokens >= 1 then
  tokens = tokens - 1
else
  wait = math.ceil((1 - tokens) / per_ms)
end
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'at_ms', now)
redis.call('PEXPIRE', KEYS[1], 120000)
return wait
"""


class SharedBucket:
    def __init__(self, redis: Redis, name: str, per_minute: int):
        self.redis = redis
        self.bucket_key = f"ct:ratelimit:{name}"
        self.blocked_key = f"ct:ratelimit:{name}:blocked_until"
        self.per_minute = per_minute
        self._script = redis.register_script(TAKE_SCRIPT)

    async def take(self) -> float:
        """0 = go ahead (a token was spent); otherwise the seconds to wait."""
        try:
            wait_ms = await self._script(keys=[self.bucket_key, self.blocked_key], args=[self.per_minute])
        except (RedisError, OSError) as error:
            logger.warning("Rate-limit bucket unavailable (%s): allowing the call.", type(error).__name__)
            return 0.0
        return int(wait_ms) / 1000

    async def block(self, seconds: float) -> None:
        """The upstream said 429: nobody calls it for `seconds` (shared by every process)."""
        try:
            time_seconds, microseconds = await self.redis.time()
            until_ms = int(time_seconds) * 1000 + int(microseconds) // 1000 + int(seconds * 1000)
            await self.redis.set(self.blocked_key, until_ms, px=int(seconds * 1000) + 1000)
        except (RedisError, OSError) as error:
            logger.warning("Could not share the upstream's 429 (%s).", type(error).__name__)
