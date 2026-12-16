"""
THE INGESTER PROCESS: python -m app.ingester

Run TWO of them (two terminals, or Docker in Phase 8): one leads, the other
waits as a hot standby.

    standby ──(gets the lock)──> leader ──(loses it / fenced)──> standby ...
       ^                            |
       └──────── SIGTERM ───────────┴──> final publish + persist, unlock, exit

THREE KINDS OF PROCESS (docs/ROADMAP.md)
  api        many copies; serves phones; holds no market of its own
  ingester   this one: exactly ONE leads and owns the live market
  worker     background jobs (Phase 3)
The API never talks to a feed; it reads what the leader wrote to Redis.

SIGNALS
SIGTERM (Docker, systemd, a deploy) and SIGINT (Ctrl-C) set `stop`. A leader
then sends its last prices and unlocks, so the standby takes over at once
from exactly those prices: a deploy costs the market well under a second
(measured in docs/PHASE_2_SUMMARY.md). A standby simply stops waiting.
"""

import asyncio
import logging
import signal

from arq.connections import ArqRedis
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core import clock
from app.core.config import settings
from app.core.logging import setup_logging
from app.core.redis_client import make_redis
from app.core.database import create_db_engine
from app.core.gc_tuning import tune_gc
from app.core.metrics import register_reader, start_metrics_server, unregister_reader
from app.core.tracing import instrument_engines, setup_tracing, shutdown_tracing
from app.ingester.candle_store import PartitionGuard
from app.ingester.alerts import AlertWatcher
from app.ingester.announcer import AlertAnnouncer
from app.ingester.metrics import IngesterMetrics
from app.ingester.engine import MarketEngine
from app.ingester.feeds import LiveClients, make_feed_factory, open_live_clients, primary_sources_for_settings
from app.ingester.leader import LeaderLock, LeadershipLost
from app.market.snapshot import FencedError

logger = logging.getLogger("app.ingester")

REDIS_TIMEOUT_SECONDS = 1.0


async def run_ingester(stop: asyncio.Event, database_url: str | None = None) -> None:
    """Standby -> leader -> standby ... until `stop` is set. (The tests pass the test database.)"""
    lock = LeaderLock(database_url or settings.database_url, wait_seconds=settings.lock_wait_seconds)
    redis = make_redis(timeout_seconds=REDIS_TIMEOUT_SECONDS)
    # Phase 7B: arq's client for the push jobs (arq pickles: no text decoding).
    queue = ArqRedis.from_url(settings.redis_url, socket_connect_timeout=REDIS_TIMEOUT_SECONDS, socket_timeout=REDIS_TIMEOUT_SECONDS)
    announcer = AlertAnnouncer(redis, queue)
    # Phase 8: what Prometheus reads (the current engine, or none on a standby).
    metrics = IngesterMetrics(announcer)
    register_reader("ingester", metrics.read)
    live: LiveClients | None = None
    if settings.market_feed == "live":
        live = open_live_clients(redis)
    feed_factory = make_feed_factory(live)
    # Phase 5: a small pool of its own for the minute partitions' DDL (never
    # the leader's connection: app/ingester/candle_store.py says why).
    ddl_engine = create_db_engine(database_url or settings.database_url, pool_size=1, max_overflow=1)
    partition_guard = PartitionGuard(async_sessionmaker(bind=ddl_engine, expire_on_commit=False))
    instrument_engines([lock.sql_engine, ddl_engine.sync_engine])  # Phase 8 (a no-op without tracing)
    try:
        while not stop.is_set():
            # Wait for the lock OR the stop signal, whichever comes first.
            waiting = asyncio.create_task(lock.acquire())
            stopping = asyncio.create_task(stop.wait())
            await asyncio.wait([waiting, stopping], return_when=asyncio.FIRST_COMPLETED)
            stopping.cancel()
            if not waiting.done():
                waiting.cancel()
                await asyncio.gather(waiting, return_exceptions=True)
                break

            engine = MarketEngine(
                lock,
                redis,
                feed_factory=feed_factory,
                publish_interval_seconds=settings.publish_interval_ms / 1000,
                persist_interval_seconds=settings.persist_interval_seconds,
                check_interval_seconds=settings.lock_check_seconds,
                primary_sources=primary_sources_for_settings,
                catalogue_check_seconds=settings.catalogue_check_seconds,
                partition_guard=partition_guard,
                alerts=AlertWatcher(
                    lock,
                    now=lambda: clock.utc_now(),
                    sync_seconds=settings.alert_sync_seconds,
                    reload_seconds=settings.alert_reload_seconds,
                    announcer=announcer,
                    push_sweep_after_seconds=settings.push_sweep_after_seconds,
                ),
                alert_interval_seconds=settings.alert_interval_ms / 1000,
            )
            metrics.engine = engine
            try:
                await engine.run(stop)
            except (LeadershipLost, FencedError) as error:
                logger.warning("Stepped down: %s. Back to standby.", error)
            finally:
                metrics.engine = None
                await lock.release()
    finally:
        unregister_reader("ingester")  # a stopped ingester reports nothing (the tests start many)
        await lock.close()
        await ddl_engine.dispose()
        if live is not None:
            await live.aclose()
        await redis.aclose()
        await queue.aclose()
        logger.info("Ingester stopped.")


def main() -> None:
    setup_logging(settings.log_level, settings.log_json)
    start_metrics_server(settings.metrics_port)
    setup_tracing("cryptotracker-ingester")
    tune_gc("ingester")  # Phase 8B

    async def with_signals() -> None:
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        loop.add_signal_handler(signal.SIGTERM, stop.set)
        loop.add_signal_handler(signal.SIGINT, stop.set)
        try:
            await run_ingester(stop)
        finally:
            shutdown_tracing()

    asyncio.run(with_signals())


if __name__ == "__main__":
    main()
