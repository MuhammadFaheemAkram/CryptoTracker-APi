"""
THE API'S VIEW OF THE MARKET: built once per change, kept in memory.

Two halves, from two places, at two speeds:

    the CATALOGUE   names, ranks, supply, sparklines        PostgreSQL
                    changes every few minutes at most        re-read every 10 s
    the PRICES      the ingester's snapshot                  Redis
                    changes up to 4 times a second           checked on every request

    GET /v1/market/coins
      1. catalogue older than catalogue_cache_seconds?  -> ONE SELECT (coins + quotes_latest)
      2. Redis: GET ct:market:seq                        -> one tiny round trip
         a new seq?                                      -> read the snapshot (Lua: seq + hash)
      3. already built for (catalogue version, seq)?     -> the ready bytes + ETag
         else                                            -> build them, keep them

So between two market batches (250 ms) every request for the list costs one
Redis GET and a dictionary lookup, however many phones ask. Each document is
also gzipped once when it's built (17.8 KB of JSON -> a few KB on the wire). That's the fix
for Phase 1's finding: a 304 used to save the phone 17.5 KB but cost the
server the same query and the same JSON as a 200.

PRICES: REDIS FIRST, POSTGRESQL AS THE FALLBACK
A coin's quote is the snapshot's when it has one, else the row in
quotes_latest (the ingester saves it every 5 s). So the list is complete:
  - before any ingester ever ran (only the seed's prices exist);
  - while Redis is DOWN: prices up to ~15 s old (5 s save + 10 s catalogue
    cache) instead of an error. Each quote carries its updatedAt, so a
    phone can tell.
After a Redis failure we don't try it again for REDIS_RETRY_SECONDS: a Redis
that hangs would otherwise cost every request its full timeout.

STALE (Phase 3)
Every quote says `"stale": true|false` (app/market/freshness.py). Staleness
changes with TIME, not only with a new batch: a coin can turn stale while
nothing else moves. So a document also remembers `fresh_until`, the moment
its first fresh quote would turn stale, and is rebuilt after it even if the
seq hasn't changed.

ONE PER PROCESS
`market_view` below is a module-level singleton, like FlagKit's snapshot
cache: every request on this process shares it. It's only ever a COPY: a
process that restarts rebuilds it from PostgreSQL and Redis on the first
request.
"""

import asyncio
import gzip
import hashlib
import json
import logging
import time
from dataclasses import dataclass
from datetime import datetime, timedelta

from redis.exceptions import RedisError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core import clock
from app.core.config import settings
from app.core.redis_client import get_redis
from app.market.freshness import stale_after_seconds
from app.market.snapshot import Snapshot, read_seq, read_snapshot
from app.models import Coin, LatestQuote
from app.schemas import CoinResponse, QuoteResponse

logger = logging.getLogger(__name__)

# Every price is in US dollars until Phase 6 adds real conversion.
MARKET_CURRENCY = "USD"
REDIS_RETRY_SECONDS = 2.0


@dataclass(frozen=True)
class Catalogue:
    """One read of PostgreSQL, already in the wire's shape."""

    version: int  # a new number for every reload
    coins: dict[str, dict]  # id -> the coin's JSON WITHOUT its quote (every coin, listed or not)
    listed: list[str]  # the listed ids, by rank
    saved_quotes: dict[str, dict]  # id -> quotes_latest's quote ({price, change24hPct, source, updatedAt})
    saved_seq: int  # the highest seq in quotes_latest
    loaded_at: float  # time.monotonic()


@dataclass(frozen=True)
class Document:
    """
    A finished response: the bytes to send, the same bytes gzipped, and the
    ETag. Built once per (catalogue, seq), so the gzip work is done once per
    market batch, never per request (FlagKit's snapshot lesson).
    """

    key: tuple
    body: bytes
    gzip_body: bytes
    etag: str
    fresh_until: datetime | None = None  # when a fresh quote in it turns stale (None: never)

    def still_valid(self, key: tuple, now: datetime) -> bool:
        if key != self.key:
            return False
        return self.fresh_until is None or now <= self.fresh_until

    @property
    def gzip_etag(self) -> str:
        """
        gzip and plain JSON are two REPRESENTATIONS of the same content, and a
        strong ETag names exact bytes, so each gets its own: "mk-3f9a" and
        "mk-3f9a-gzip". Either one in If-None-Match gets a 304.
        """
        return self.etag[:-1] + '-gzip"'


def make_document(key: tuple, prefix: str, body: bytes, fresh_until: datetime | None = None) -> Document:
    # mtime=0: gzip writes a timestamp into its header; with a fixed one the
    # same JSON always gives the same gzip bytes, on every process.
    return Document(key, body, gzip.compress(body, compresslevel=6, mtime=0), document_etag(prefix, body), fresh_until)


def with_staleness(quote: dict, now: datetime) -> tuple[dict, datetime | None]:
    """
    A wire quote + its "stale" flag, and the moment it WILL turn stale
    (None when it already is).
    """
    limit = datetime.fromisoformat(quote["updatedAt"]) + timedelta(seconds=stale_after_seconds(quote["source"]))
    result = dict(quote)
    result["stale"] = now > limit
    if result["stale"]:
        return result, None
    return result, limit


def earliest(first: datetime | None, second: datetime | None) -> datetime | None:
    if first is None:
        return second
    if second is None:
        return first
    return min(first, second)


def document_etag(prefix: str, body: bytes) -> str:
    """
    A strong ETag from the bytes we send. Our bytes are deterministic (the
    same market always builds the same JSON), so hashing them is enough:
    no second, sorted serialization like http_cache.content_etag needs for
    a dict of unknown order.
    """
    return f'"{prefix}-{hashlib.sha256(body).hexdigest()[:16]}"'


def wire_quote(snapshot_entry: dict) -> dict:
    """The snapshot's quote (which also names its coin) -> the nested quote's shape."""
    return {
        "price": snapshot_entry["price"],
        "change24hPct": snapshot_entry["change24hPct"],
        "source": snapshot_entry["source"],
        "updatedAt": snapshot_entry["updatedAt"],
    }


def to_bytes(body: dict) -> bytes:
    return json.dumps(body, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


class MarketView:
    def __init__(self):
        self._catalogue: Catalogue | None = None
        self._next_version = 1
        self._reload_lock = asyncio.Lock()
        self._live: Snapshot | None = None
        self._redis_retry_at = 0.0
        self._redis_failing = False
        self._documents: dict[str, Document] = {}

    def forget(self) -> None:
        """Drop everything (the tests do, between tests)."""
        self.__init__()

    # --- The two halves -------------------------------------------------------

    async def catalogue(self, db: AsyncSession) -> Catalogue:
        current = self._catalogue
        if current is not None and time.monotonic() - current.loaded_at < settings.catalogue_cache_seconds:
            return current
        async with self._reload_lock:
            # Another request may have reloaded it while we waited for the lock.
            current = self._catalogue
            if current is not None and time.monotonic() - current.loaded_at < settings.catalogue_cache_seconds:
                return current
            self._catalogue = await self._load_catalogue(db)
            return self._catalogue

    async def _load_catalogue(self, db: AsyncSession) -> Catalogue:
        """ONE statement: every coin with its saved quote (LEFT JOIN: a coin may have none)."""
        statement = (
            select(Coin, LatestQuote)
            .outerjoin(LatestQuote, LatestQuote.coin_id == Coin.id)
            .order_by(Coin.rank.asc().nulls_last(), Coin.id)
        )
        coins = {}
        listed = []
        saved_quotes = {}
        saved_seq = 0
        for coin, quote in await db.execute(statement):
            coin_json = CoinResponse(
                id=coin.id,
                symbol=coin.symbol,
                name=coin.name,
                rank=coin.rank,
                market_cap=coin.market_cap,
                volume_24h=coin.volume_24h,
                circulating_supply=coin.circulating_supply,
                total_supply=coin.total_supply,
                all_time_high=coin.all_time_high,
                sparkline_7d=coin.sparkline_7d,
                quote=None,
            ).model_dump(mode="json", by_alias=True)
            coins[coin.id] = coin_json
            if coin.is_listed:
                listed.append(coin.id)
            if quote is not None:
                saved_quotes[coin.id] = QuoteResponse(
                    price=quote.price,
                    change_24h_pct=quote.change_24h_pct,
                    source=quote.source,
                    updated_at=quote.quoted_at,
                ).model_dump(mode="json", by_alias=True, exclude={"stale"})  # added per request: it changes with time
                if quote.seq > saved_seq:
                    saved_seq = quote.seq
        version = self._next_version
        self._next_version = self._next_version + 1
        return Catalogue(version, coins, listed, saved_quotes, saved_seq, time.monotonic())

    async def live(self) -> Snapshot | None:
        """
        The ingester's snapshot, or None (no snapshot yet, or Redis down).
        Usually ONE GET: the full snapshot is read only when its seq moved.
        """
        if time.monotonic() < self._redis_retry_at:
            return None
        redis = get_redis()
        try:
            seq = await read_seq(redis)
            if seq is None:
                self._live = None
            elif self._live is None or self._live.seq != seq:
                self._live = await read_snapshot(redis)
        except (RedisError, OSError) as error:
            self._redis_retry_at = time.monotonic() + REDIS_RETRY_SECONDS
            if not self._redis_failing:
                logger.warning("Redis unreachable (%s): serving prices from PostgreSQL.", type(error).__name__)
                self._redis_failing = True
            return None
        if self._redis_failing:
            logger.info("Redis is back: serving live prices again.")
            self._redis_failing = False
        return self._live

    # --- Documents ------------------------------------------------------------

    @staticmethod
    def quote_for(coin_id: str, catalogue: Catalogue, live: Snapshot | None) -> dict | None:
        if live is not None:
            entry = live.quotes.get(coin_id)
            if entry is not None:
                return wire_quote(entry)
        return catalogue.saved_quotes.get(coin_id)

    async def coins_document(self, db: AsyncSession) -> Document:
        """GET /v1/market/coins, built at most once per (catalogue, seq) and staleness change."""
        catalogue = await self.catalogue(db)
        live = await self.live()
        key = (catalogue.version, live.seq if live is not None else None)
        now = clock.utc_now()
        cached = self._documents.get("coins")
        if cached is not None and cached.still_valid(key, now):
            return cached
        coins = []
        fresh_until = None
        for coin_id in catalogue.listed:
            coin = dict(catalogue.coins[coin_id])
            quote = self.quote_for(coin_id, catalogue, live)
            if quote is not None:
                quote, turns_stale = with_staleness(quote, now)
                fresh_until = earliest(fresh_until, turns_stale)
            coin["quote"] = quote
            coins.append(coin)
        document = make_document(key, "mk", to_bytes({"currency": MARKET_CURRENCY, "coins": coins}), fresh_until)
        self._documents["coins"] = document
        return document

    async def quotes_document(self, db: AsyncSession) -> Document:
        """GET /v1/market/quotes: every listed coin's quote, in rank order, with the seq."""
        catalogue = await self.catalogue(db)
        live = await self.live()
        key = (catalogue.version, live.seq if live is not None else None)
        now = clock.utc_now()
        cached = self._documents.get("quotes")
        if cached is not None and cached.still_valid(key, now):
            return cached
        quotes = []
        fresh_until = None
        for coin_id in catalogue.listed:
            quote = self.quote_for(coin_id, catalogue, live)
            if quote is not None:
                quote, turns_stale = with_staleness(quote, now)
                fresh_until = earliest(fresh_until, turns_stale)
                quotes.append({"coinId": coin_id, **quote})
        seq = catalogue.saved_seq
        if live is not None:
            seq = live.seq
        document = make_document(key, "mq", to_bytes({"currency": MARKET_CURRENCY, "seq": seq, "quotes": quotes}), fresh_until)
        self._documents["quotes"] = document
        return document

    async def coin(self, db: AsyncSession, coin_id: str) -> dict | None:
        """One coin (listed or not) with its quote, or None. Small: built per request."""
        catalogue = await self.catalogue(db)
        coin_json = catalogue.coins.get(coin_id)
        if coin_json is None:
            return None
        coin = dict(coin_json)
        quote = self.quote_for(coin_id, catalogue, await self.live())
        if quote is not None:
            quote, _ = with_staleness(quote, clock.utc_now())
        coin["quote"] = quote
        return {"currency": MARKET_CURRENCY, "coin": coin}


market_view = MarketView()
