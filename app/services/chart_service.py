"""
CHARTS (Phase 5): GET /v1/market/coins/{id}/chart?range=LIVE|1D|7D|1M|1Y|ALL

    request ──> Redis: the coin's cached chart for this range, and the
                generation of the candles it was built from (one round trip)
        │
        ├─ cached, same generation, its next bucket not closed yet ──> the ready bytes
        │
        └─ otherwise ──> one GROUP BY query on candles_1m / 1h / 1d (app/market/candles.py
                         says which) ──> JSON + gzip, built once ──> Redis, until the
                         next bucket closes

CACHED UNTIL EXACTLY WHEN IT CHANGES
A chart shows closed buckets only, so its content is fixed until its next
bucket closes (plus the writer's grace): a 1D chart (5-minute buckets) can
be cached ~5 minutes, a 1Y chart (days) until tomorrow. The key expires at
that moment, and the answer says it: `nextUpdateAt` in the body,
so a phone knows when asking again is worth it.

...UNLESS THE PAST CHANGES
The worker replaces provisional minutes with the exchange's, fills gaps,
adds history. Then it increments the coin's generation for that table
(app/services/candle_sync.py), and a cached chart built from an older
generation is rebuilt at the next request. Keys don't have to be found and
deleted: they stop matching ("generational keys").

ONE BUILD PER PROCESS AT A TIME (single flight)
When a popular chart expires, a hundred phones may ask in the same second.
The first request of a process builds it; the others of that process wait
for it and read the result, instead of running the same query a hundred
times. (Across processes, each builds once: a handful of queries, not a
hundred.)

REDIS DOWN: charts are built from PostgreSQL for every request. Slower,
still correct.
"""

import asyncio
import json
import math
import logging
from datetime import datetime

from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core import clock
from app.core.exceptions import NotFoundError
from app.domain.money import decimal_to_text
from app.market.candles import RANGES, ChartRange, chart_window, resolution_label
from app.models.candle import DayCandle
from app.models.coin import Coin
from app.schemas.common import utc_z_text
from app.services.candle_sync import generation_key
from app.services.market_view import Document, make_document

logger = logging.getLogger(__name__)

ETAG_PREFIX = "ch"
TABLE_NAMES = {"1m": "candles_1m", "1h": "candles_1h", "1d": "candles_1d"}

POINTS_SQL = """
SELECT date_bin(CAST(:width AS interval), bucket_start, CAST(:origin AS timestamptz)) AS bucket,
       (array_agg(open ORDER BY bucket_start))[1] AS open,
       max(high) AS high,
       min(low) AS low,
       (array_agg(close ORDER BY bucket_start DESC))[1] AS close,
       sum(volume) AS volume
FROM {table}
WHERE coin_id = :coin_id AND bucket_start >= :start AND bucket_start < :end
GROUP BY bucket
ORDER BY bucket
"""


def cache_key(coin_id: str, range_name: str) -> str:
    return f"ct:chart:{coin_id}:{range_name}"


def money_or_null(value) -> str | None:
    if value is None:
        return None
    return decimal_to_text(value)


class ChartService:
    def __init__(self, db: AsyncSession, redis: Redis):
        self.db = db
        self.redis = redis

    async def chart(self, coin_id: str, range_name: str) -> tuple[Document, datetime]:
        """The chart's ready bytes, and when it changes next. Raises NotFoundError."""
        chart = RANGES[range_name]
        key = cache_key(coin_id, range_name)
        cached = await self._read_cache(key, chart, coin_id)
        if cached is not None:
            return cached
        async with build_lock(key):
            # Another request of this process may have built it while we waited.
            cached = await self._read_cache(key, chart, coin_id)
            if cached is not None:
                return cached
            return await self._build(key, chart, coin_id)

    async def _read_cache(self, key: str, chart: ChartRange, coin_id: str) -> tuple[Document, datetime] | None:
        try:
            async with self.redis.pipeline(transaction=False) as pipe:
                pipe.get(generation_key(chart.table, coin_id))
                pipe.hgetall(key)
                generation, entry = await pipe.execute()
        except (RedisError, OSError):
            return None
        if not entry:
            return None
        current = (generation or b"0").decode()
        if entry.get(b"generation", b"").decode() != current:
            return None
        next_update_at = datetime.fromisoformat(entry[b"next"].decode())
        if clock.utc_now() >= next_update_at:
            return None
        document = Document(key=(key,), body=entry[b"body"], gzip_body=entry[b"gzip"], etag=entry[b"etag"].decode())
        return document, next_update_at

    async def _build(self, key: str, chart: ChartRange, coin_id: str) -> tuple[Document, datetime]:
        # The generation BEFORE the query: if the worker bumps it while we
        # read, the cache entry carries the older number and is rebuilt.
        try:
            generation = (await self.redis.get(generation_key(chart.table, coin_id)) or b"0").decode()
        except (RedisError, OSError):
            generation = None
        exists = await self.db.scalar(select(func.count()).select_from(Coin).where(Coin.id == coin_id))
        if not exists:
            raise NotFoundError(f"No coin with the id '{coin_id}'.")
        now = clock.utc_now()
        first = None
        if chart.span is None:
            first = await self.db.scalar(select(func.min(DayCandle.bucket_start)).where(DayCandle.coin_id == coin_id))
        window = chart_window(chart, now, first)
        rows = await self.db.execute(
            text(POINTS_SQL.format(table=TABLE_NAMES[chart.table])),
            {"width": window.width, "origin": window.origin, "coin_id": coin_id, "start": window.start, "end": window.end},
        )
        points = []
        for row in rows.all():
            points.append(
                {
                    "time": utc_z_text(row.bucket),
                    "open": decimal_to_text(row.open),
                    "high": decimal_to_text(row.high),
                    "low": decimal_to_text(row.low),
                    "close": decimal_to_text(row.close),
                    "volume": money_or_null(row.volume),
                }
            )
        body = {
            "coinId": coin_id,
            "currency": "USD",
            "range": chart.name,
            "resolution": resolution_label(window.width),
            "from": utc_z_text(window.start),
            "to": utc_z_text(window.end),
            "nextUpdateAt": utc_z_text(window.next_update_at),
            "points": points,
        }
        raw = json.dumps(body, separators=(",", ":")).encode("utf-8")
        document = make_document((key,), ETAG_PREFIX, raw)
        if generation is not None:
            await self._write_cache(key, document, generation, window.next_update_at)
        return document, window.next_update_at

    async def _write_cache(self, key: str, document: Document, generation: str, next_update_at: datetime) -> None:
        try:
            async with self.redis.pipeline(transaction=True) as pipe:
                pipe.delete(key)
                pipe.hset(key, mapping={
                    "body": document.body,
                    "gzip": document.gzip_body,
                    "etag": document.etag,
                    "generation": generation,
                    "next": next_update_at.isoformat(),
                })
                # EXPIRE with OUR count of seconds, not EXPIREAT: Redis's
                # clock may not be ours (found by the tests: a frozen clock
                # two days behind made every entry expire as it was written).
                seconds = max(1, math.ceil((next_update_at - clock.utc_now()).total_seconds()))
                pipe.expire(key, seconds)
                await pipe.execute()
        except (RedisError, OSError) as error:
            logger.warning("Chart not cached (%s): built from PostgreSQL each time until Redis is back.", type(error).__name__)


# One lock per chart key, per process (at most coins x 6 ranges). An
# asyncio.Lock belongs to one event loop: a new loop (each test has its own)
# starts a new set.
_build_locks: dict[str, asyncio.Lock] = {}
_locks_loop: asyncio.AbstractEventLoop | None = None


def build_lock(key: str) -> asyncio.Lock:
    global _locks_loop
    loop = asyncio.get_running_loop()
    if _locks_loop is not loop:
        _build_locks.clear()
        _locks_loop = loop
    lock = _build_locks.get(key)
    if lock is None:
        lock = asyncio.Lock()
        _build_locks[key] = lock
    return lock
