"""
THE WORKER (Phase 3): scheduled background jobs, with arq.

    python -m app.worker

    every 5 min (and at start)    refresh_catalogue_job   CoinGecko -> coins
    every 30 min (and at start)   refresh_sources_job     Coinbase's products -> coin_sources
    after a rename                refresh_sources_job     at once (the new symbol may be on Coinbase)

    Phase 5, candles (app/services/candle_sync.py):
    daily 00:05 (and at start)    maintain_candles_job    minute partitions: create ahead, drop old
    every 5 min (and at start)    sync_candles_job        the exchanges' minutes (final), first-run
                                                          history, CoinGecko's hours and days
    every minute                  rollup_candles_job      the last 3 hours from minutes, 2 days from hours
    hourly at :02 (and at start)  sparklines_job          7-day sparklines from hourly candles

    Phase 6A:
    hourly at :17 (and at start)  refresh_fx_job          the ECB's rates for the days we don't have
                                                          (the first run: everything since 2010),
                                                          then final rates for provisional transactions (6B)

    Phase 7B, push (app/services/push_delivery.py):
    after every flush that fired  push_alerts_job         queued by the ingester: those notifications, now
    every 5 s                     sweep_pushes_job        the outbox's safety net: what nobody took, retries,
                                                          expiry (10 min), lost leases
    daily 03:40                   prune_devices_job       installations not seen for 60 days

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

import asyncio
import functools
import logging
import time
import uuid

from arq import cron
from arq.connections import RedisSettings

from app.core import clock
from app.core.config import settings
from app.core.database import SessionLocal, engine
from app.core.gc_tuning import tune_gc
from app.core.metrics import JOB_FAILURES, JOB_SECONDS, PUSHES
from app.core.tracing import setup_tracing, shutdown_tracing, traced_job
from app.core.push import FcmPushSender, get_sender
from app.core.redis_client import make_redis
from app.integrations.coinbase import CoinbaseCandles, CoinbaseError, fetch_products
from app.integrations.coingecko import CoinGeckoClient, CoinGeckoError
from app.integrations.frankfurter import FrankfurterClient, FxSourceError
from app.integrations.http import make_http_client
from app.integrations.rate_limit import SharedBucket
from app.market.candles import backfill_enabled
from app.services.candle_partitions import maintain_partitions
from app.services.candle_sync import bump_generations, refresh_sparklines, rollup_recent, sync_candles
from app.services.catalogue_refresh import refresh_catalogue
from app.services.fx import refresh_rates
from app.services.device_service import remove_stale_devices
from app.services.portfolio_service import refix_provisional_rates
from app.services.push_delivery import claim_by_ids, claim_due, deliver
from app.services.sources_refresh import refresh_sources

logger = logging.getLogger("app.worker")


def observed_job(job):
    """
    Phase 8: every job's time in ct_job_seconds{job} and its failures in
    ct_job_failures_total{job}. functools.wraps keeps the name: arq names jobs
    and crons by the function's name, and the ingester queues "push_alerts_job".
    """

    traced = traced_job(job)  # and a span per run (app/core/tracing.py)

    @functools.wraps(job)
    async def run(ctx: dict, *args, **kwargs):
        started = time.perf_counter()
        try:
            return await traced(ctx, *args, **kwargs)
        except Exception:
            JOB_FAILURES.labels(job.__name__).inc()
            raise
        finally:
            JOB_SECONDS.labels(job.__name__).observe(time.perf_counter() - started)

    return run


def count_pushes(report, expired: int = 0, given_up: int = 0) -> None:
    """Phase 8: each delivery's outcomes into ct_pushes_total{outcome}."""
    outcomes = {
        "sent": report.sent, "skipped": report.skipped, "failed": report.failed, "retrying": report.retrying,
        "expired": expired, "given_up": given_up,
    }
    for outcome, count in outcomes.items():
        if count:
            PUSHES.labels(outcome).inc(count)


def make_coingecko_client(redis, transport=None) -> CoinGeckoClient:
    """The ONE way to build CoinGecko's client: the shared budget, the optional key."""
    api_key = None
    if settings.coingecko_api_key is not None:
        api_key = settings.coingecko_api_key.get_secret_value()
    http = make_http_client(settings.coingecko_base_url, transport=transport)
    bucket = SharedBucket(redis, "coingecko", settings.coingecko_calls_per_minute)
    return CoinGeckoClient(http, bucket, api_key)


def make_coinbase_candles(redis, http) -> CoinbaseCandles:
    """Coinbase's REST candles with the shared budget (Phase 5)."""
    return CoinbaseCandles(http, SharedBucket(redis, "coinbase_rest", settings.coinbase_rest_calls_per_minute))


async def startup(ctx: dict) -> None:
    setup_tracing("cryptotracker-worker", [engine.sync_engine])  # Phase 8 (a no-op unless OTEL_ENABLED)
    ctx["app_redis"] = make_redis(timeout_seconds=2.0)
    ctx["coingecko"] = make_coingecko_client(ctx["app_redis"])
    ctx["coinbase_http"] = make_http_client(settings.coinbase_rest_url)
    ctx["coinbase_candles"] = make_coinbase_candles(ctx["app_redis"], ctx["coinbase_http"])
    ctx["fx_http"] = make_http_client(settings.fx_base_url)
    ctx["push"] = get_sender()
    if isinstance(ctx["push"], FcmPushSender):
        # The first FCM call costs ~1 s (an OAuth token + a connection): pay it
        # now, not on the first alert. Never blocks the start for long.
        try:
            async with asyncio.timeout(10):
                logger.info("Push: %s.", await ctx["push"].warm_up())
        except Exception as error:  # noqa: BLE001 - the worker must start anyway
            logger.warning("Push: FCM warm-up failed (%s: %s); pushes will retry.", type(error).__name__, error)
    tune_gc("worker")  # Phase 8B
    logger.info(
        "Worker started (CoinGecko key: %s; push: %s).",
        "yes" if settings.coingecko_api_key else "no, keyless", settings.push_provider,
    )


async def shutdown(ctx: dict) -> None:
    shutdown_tracing()  # Phase 8: send the last spans
    await ctx["coingecko"].http.aclose()
    await ctx["coinbase_http"].aclose()
    await ctx["fx_http"].aclose()
    await ctx["app_redis"].aclose()


@observed_job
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


@observed_job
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


@observed_job
async def maintain_candles_job(ctx: dict) -> str:
    async with SessionLocal() as db:
        created, dropped = await maintain_partitions(db, clock.utc_now().date())
        await db.commit()
    return f"{len(created)} partitions created, {len(dropped)} dropped"


@observed_job
async def sync_candles_job(ctx: dict) -> str:
    if not backfill_enabled():
        return "skipped: the simulated market has no exchange history (CANDLE_BACKFILL=true to force)"
    report = await sync_candles(SessionLocal, ctx["coinbase_candles"], ctx["coingecko"], clock.utc_now(),
                                settings.candle_sync_budget_seconds, settings.candle_sync_concurrency)
    await bump_generations(ctx["app_redis"], report.changed)
    if report.errors:
        logger.warning("Candle sync: %s.", report)
    else:
        logger.info("Candle sync: %s.", report)
    return str(report)


@observed_job
async def rollup_candles_job(ctx: dict) -> str:
    async with SessionLocal() as db:
        changed = await rollup_recent(db, clock.utc_now())
    await bump_generations(ctx["app_redis"], changed)
    return f"{len(changed['1h'])} coins' hours, {len(changed['1d'])} coins' days changed"


@observed_job
async def sparklines_job(ctx: dict) -> str:
    async with SessionLocal() as db:
        updated = await refresh_sparklines(db, clock.utc_now())
    return f"{updated} sparklines from candles"


@observed_job
async def refresh_fx_job(ctx: dict) -> str:
    """
    Hourly, whatever MARKET_FEED says: real rates are right for the simulated
    market too (its prices are USD like the real ones). Offline, the call
    fails, the error is logged, and the API keeps serving the last rates
    with "stale" once they're old.
    """
    async with SessionLocal() as db:
        try:
            added = await refresh_rates(db, FrankfurterClient(ctx["fx_http"]), clock.utc_now().date())
        except FxSourceError as error:
            logger.warning("FX refresh failed: %s (the last rates stay in use).", error)
            return f"failed: {error}"
        # Phase 6B: transactions entered before their day's rate was published
        # get it now (app/models/portfolio.py, "provisional, then final").
        refixed = await refix_provisional_rates(db, clock.utc_now())
    return f"{added} rates added, {refixed} transactions given their final rate"


@observed_job
async def push_alerts_job(ctx: dict, notification_ids: list[str], trace_context: dict | None = None) -> str:
    """
    Queued by the ingester right after a flush committed these notifications
    (app/ingester/announcer.py). Rows the sweeper already took, or that are
    too old, simply aren't claimed.
    """
    ids = []
    for value in notification_ids:
        ids.append(uuid.UUID(value))
    async with SessionLocal() as db:
        claimed = await claim_by_ids(db, ids, clock.utc_now())
        report = await deliver(db, ctx["push"], claimed)
    count_pushes(report)
    if report.notifications:
        logger.info("Pushed: %s.", report)
    return str(report)


@observed_job
async def sweep_pushes_job(ctx: dict) -> str:
    """The outbox's safety net (see the top): usually finds nothing."""
    async with SessionLocal() as db:
        claimed, expired, given_up = await claim_due(db, clock.utc_now())
        report = await deliver(db, ctx["push"], claimed)
    count_pushes(report, expired, given_up)
    if report.notifications or expired or given_up:
        logger.info("Push sweep: %s; %s expired, %s given up.", report, expired, given_up)
    return f"{report}; {expired} expired, {given_up} given up"


@observed_job
async def prune_devices_job(ctx: dict) -> str:
    async with SessionLocal() as db:
        removed = await remove_stale_devices(db, clock.utc_now(), settings.device_stale_days)
        await db.commit()
    return f"{removed} installations not seen for {settings.device_stale_days} days removed"


def every_n_minutes(n: int, offset: int = 0) -> set[int]:
    minutes = set()
    for minute in range(offset % n, 60, n):
        minutes.add(minute)
    return minutes


class WorkerSettings:
    functions = [refresh_catalogue_job, refresh_sources_job, maintain_candles_job, sync_candles_job,
                 rollup_candles_job, sparklines_job, refresh_fx_job, push_alerts_job, sweep_pushes_job,
                 prune_devices_job]
    cron_jobs = [
        cron(refresh_catalogue_job, minute=every_n_minutes(settings.catalogue_refresh_minutes), run_at_startup=True),
        cron(refresh_sources_job, minute={7, 37}, run_at_startup=True),
        cron(maintain_candles_job, hour={0}, minute={5}, run_at_startup=True),
        # Offset by 1 minute from the 5-minute marks: the catalogue refresh
        # shares CoinGecko's budget.
        cron(sync_candles_job, minute=every_n_minutes(5, offset=1), run_at_startup=True),
        # 10 s past the minute: the leader's last write of the minute that
        # just closed (every 5 s) is in by then.
        cron(rollup_candles_job, second={10}),
        cron(sparklines_job, minute={2}, run_at_startup=True),
        # The ECB publishes around 16:00 Frankfurt time on business days: an
        # hourly check has it here within the hour, for one small request.
        cron(refresh_fx_job, minute={17}, run_at_startup=True),
        # Phase 7B. Every 5 s: the queued job takes nearly every row first, so
        # a sweep is one index read that finds nothing.
        cron(sweep_pushes_job, second=set(range(0, 60, 5)), run_at_startup=True),
        cron(prune_devices_job, hour={3}, minute={40}),
    ]
    redis_settings = RedisSettings.from_dsn(settings.redis_url)
    on_startup = startup
    on_shutdown = shutdown
    job_timeout = 120
    # Phase 7B: push jobs run next to a long candle sync without waiting.
    max_jobs = 8
    # arq looks for queued jobs this often (its default is 0.5 s): a price
    # alert's push waits for this poll, so it's part of trigger -> push.
    poll_delay = 0.1
