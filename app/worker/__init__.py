"""
THE WORKER (Phase 3): scheduled background jobs, with arq.

    python -m app.worker

    every 5 min (and at start)    refresh_catalogue_job   CoinGecko -> coins
    every 30 min (and at start)   refresh_sources_job     Coinbase's products -> coin_sources
    after a rename                refresh_sources_job     at once (the new symbol may be on Coinbase)

WHY A THIRD PROCESS
The API answers requests; the ingester leads the market. A slow CoinGecko
call must delay neither, and neither should restart because of it. arq runs
the jobs from Redis (the same Redis, its own `arq:*` keys), so later phases
add FX rates, candle roll-ups and push delivery here (docs/ROADMAP.md).

SEVERAL WORKERS? arq gives each cron run a job id, so two workers don't both
refresh the catalogue at 12:05 (each one does run its jobs once at start).
And the CoinGecko budget is shared through Redis whatever runs
(app/integrations/rate_limit.py).

Android analogy: WorkManager's PeriodicWorkRequest, with unique work names.
"""

import logging

from arq import cron
from arq.connections import RedisSettings

from app.core.config import settings
from app.core.database import SessionLocal
from app.core.redis_client import make_redis
from app.integrations.coinbase import CoinbaseError, fetch_products
from app.integrations.coingecko import CoinGeckoClient, CoinGeckoError
from app.integrations.http import make_http_client
from app.integrations.rate_limit import SharedBucket
from app.services.catalogue_refresh import refresh_catalogue
from app.services.sources_refresh import refresh_sources

logger = logging.getLogger("app.worker")


def make_coingecko_client(redis, transport=None) -> CoinGeckoClient:
    """The ONE way to build CoinGecko's client: the shared budget, the optional key."""
    api_key = None
    if settings.coingecko_api_key is not None:
        api_key = settings.coingecko_api_key.get_secret_value()
    http = make_http_client(settings.coingecko_base_url, transport=transport)
    bucket = SharedBucket(redis, "coingecko", settings.coingecko_calls_per_minute)
    return CoinGeckoClient(http, bucket, api_key)


async def startup(ctx: dict) -> None:
    ctx["app_redis"] = make_redis(timeout_seconds=2.0)
    ctx["coingecko"] = make_coingecko_client(ctx["app_redis"])
    ctx["coinbase_http"] = make_http_client(settings.coinbase_rest_url)
    logger.info("Worker started (CoinGecko key: %s).", "yes" if settings.coingecko_api_key else "no, keyless")


async def shutdown(ctx: dict) -> None:
    await ctx["coingecko"].http.aclose()
    await ctx["coinbase_http"].aclose()
    await ctx["app_redis"].aclose()


async def refresh_catalogue_job(ctx: dict) -> str:
    async with SessionLocal() as db:
        try:
            report = await refresh_catalogue(db, ctx["coingecko"])
        except CoinGeckoError as error:
            logger.warning("Catalogue refresh failed (%s): keeping the last good data.", error)
            return f"failed: {error}"
    logger.info("Catalogue refreshed: %s.", report)
    if report.renamed:
        # The new symbol may be on Coinbase now: map it without waiting 30 min.
        await ctx["redis"].enqueue_job("refresh_sources_job", _job_id="refresh_sources:after-rename")
    return str(report)


async def refresh_sources_job(ctx: dict) -> str:
    try:
        products = await fetch_products(ctx["coinbase_http"])
    except CoinbaseError as error:
        logger.warning("Coinbase's product list unavailable (%s): keeping the current sources.", error)
        return f"failed: {error}"
    async with SessionLocal() as db:
        report = await refresh_sources(db, products)
    logger.info("Sources refreshed: %s.", report)
    return str(report)


def every_n_minutes(n: int, offset: int = 0) -> set[int]:
    minutes = set()
    for minute in range(offset % n, 60, n):
        minutes.add(minute)
    return minutes


class WorkerSettings:
    functions = [refresh_catalogue_job, refresh_sources_job]
    cron_jobs = [
        cron(refresh_catalogue_job, minute=every_n_minutes(settings.catalogue_refresh_minutes), run_at_startup=True),
        cron(refresh_sources_job, minute={7, 37}, run_at_startup=True),
    ]
    redis_settings = RedisSettings.from_dsn(settings.redis_url)
    on_startup = startup
    on_shutdown = shutdown
    job_timeout = 120
    max_jobs = 4
