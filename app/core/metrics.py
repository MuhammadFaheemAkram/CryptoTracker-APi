"""
METRICS (Phase 8): the numbers that say whether a market is healthy, in the
Prometheus text format, scraped every 5 s by Prometheus (docker-compose.yml).

    api        GET /metrics (blocked at nginx: only Prometheus, inside, reads it)
    ingester   a tiny HTTP server on METRICS_PORT (9101 in Compose)
    worker     the same

WHAT MATTERS FOR A MARKET (and where each number comes from):

    is the market moving?     ct_feed_lag_seconds{source}        exchange time -> batch published (ingester)
                              ct_market_quotes_stale             quotes older than their freshness limit
                              ct_ingester_leader                 1 on the leader, 0 on the standby
    did bad data get in?      ct_ticks_total{outcome}            applied / unchanged / ignored_* / jumps held, rejected
    do phones get it fast?    ct_hub_batch_age_seconds           exchange time -> this API replica's hub
                              ct_stream_send_seconds             one websocket send (a slow phone shows here)
                              ct_stream_connections              open sockets on this replica
                              ct_stream_closed_total{reason}     slow_consumer, max_age, server_restart, ...
                              ct_hub_events_total{event}         gaps, resyncs, Redis losses, stale pushes
    do alerts arrive?         ct_alerts_total{event}             checks, fired, refused, re-armed, stale skipped
                              ct_pushes_total{outcome}           sent / skipped / failed / retrying / expired
                              ct_fcm_send_seconds                Google's round trip
    is the worker keeping up? ct_job_seconds{job}, ct_job_failures_total{job}
    the REST API              ct_http_request_seconds{method,route,status}

Android analogy: Firebase Performance's custom traces and counters, but
pulled by a server every few seconds instead of uploaded by each phone.

TWO KINDS OF METRIC, ON PURPOSE:
- Counters the code ALREADY keeps (MarketState.applied, AlertWatcher.fired,
  QuoteHub.gaps, ...) are READ at scrape time by a small collector
  (`register_reader`). The price path (50 trades a second, 4,000 sockets)
  pays nothing; the scrape reads a few integers every 5 s.
- Distributions (a lag, a send time) need a Histogram observed in the code,
  once per batch or per message, never per quote per socket.

ONE REGISTRY PER PROCESS (not prometheus_client's global one): the tests
build many hubs and engines; readers registered by NAME replace each other
instead of failing as duplicates.
"""

import gc
import logging
import time
from collections.abc import Callable, Iterable

from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry,
    Counter,
    Histogram,
    PlatformCollector,
    ProcessCollector,
    generate_latest,
    start_http_server,
)
from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily, HistogramMetricFamily, Metric
from prometheus_client.registry import Collector

logger = logging.getLogger(__name__)

REGISTRY = CollectorRegistry(auto_describe=False)
# CPU seconds and memory of THIS process (Linux only: /proc), Python's version.
ProcessCollector(registry=REGISTRY)
PlatformCollector(registry=REGISTRY)

# Buckets for lags measured in a real-time pipeline: 10 ms to 30 s.
LAG_BUCKETS = (0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30)
# Buckets for quick I/O (a send, an FCM call, a job): 1 ms to 60 s.
IO_BUCKETS = (0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60)

# ---------------------------------------------------------------------------
# Distributions, observed in the code
# ---------------------------------------------------------------------------
FEED_LAG = Histogram(
    "ct_feed_lag_seconds", "Exchange time of a price -> the batch carrying it published to Redis (ingester).",
    ["source"], buckets=LAG_BUCKETS, registry=REGISTRY,
)
HUB_BATCH_AGE = Histogram(
    "ct_hub_batch_age_seconds", "Exchange time of a batch's newest price -> this API replica's hub received it.",
    buckets=LAG_BUCKETS, registry=REGISTRY,
)
STREAM_SEND = Histogram(
    "ct_stream_send_seconds", "One WebSocket send to one phone (a slow phone makes it long).",
    buckets=IO_BUCKETS, registry=REGISTRY,
)
STREAM_CLOSED = Counter(
    "ct_stream_closed", "Sockets closed on this replica, by reason (left = the phone closed it).",
    ["reason"], registry=REGISTRY,
)
FCM_SEND = Histogram(
    "ct_fcm_send_seconds", "One call to the push sender (FCM's round trip, up to 500 pushes).",
    buckets=IO_BUCKETS, registry=REGISTRY,
)
PUSHES = Counter(
    "ct_pushes", "Notifications by push outcome (worker).", ["outcome"], registry=REGISTRY,
)
JOB_SECONDS = Histogram(
    "ct_job_seconds", "Worker jobs, by job.", ["job"], buckets=IO_BUCKETS, registry=REGISTRY,
)
JOB_FAILURES = Counter(
    "ct_job_failures", "Worker jobs that raised, by job.", ["job"], registry=REGISTRY,
)
HTTP_REQUESTS = Histogram(
    "ct_http_request_seconds", "REST requests by method, route template and status (API).",
    ["method", "route", "status"], buckets=IO_BUCKETS, registry=REGISTRY,
)


# ---------------------------------------------------------------------------
# Python's garbage collector: how long each collection stops the process
# ---------------------------------------------------------------------------
# Phase 8B's load test: under 4,000 sockets, BOTH API replicas froze for
# 0.2-0.7 s every 10-15 s, within a second of each other, every route at
# once (even /health). Equal load means equal allocation rates, so their
# full collections came due together, and a full collection walks every
# living object: thousands of sockets' worth. This makes that visible.
#
# The callback runs IN THE MIDDLE OF whatever code allocated the object that
# started the collection. So it takes no lock and logs nothing (if that code
# held the same lock, the process would deadlock); it only adds to plain
# numbers, which the collector below reads at scrape time.
#
# Android analogy: the "GC freed ... paused 210ms" lines in logcat, and
# why Android's ART moved to a concurrent collector.
GC_BUCKETS = (0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5)


class GcPauses(Collector):
    def __init__(self):
        self.started_at: float | None = None
        self.counts = {generation: [0] * (len(GC_BUCKETS) + 1) for generation in (0, 1, 2)}  # last = +Inf
        self.sums = {generation: 0.0 for generation in (0, 1, 2)}

    def callback(self, phase: str, info: dict) -> None:
        if phase == "start":
            self.started_at = time.perf_counter()
            return
        if self.started_at is None:
            return
        took = time.perf_counter() - self.started_at
        self.started_at = None
        generation = info.get("generation", 2) if info.get("generation") in (0, 1, 2) else 2
        slot = 0
        while slot < len(GC_BUCKETS) and took > GC_BUCKETS[slot]:
            slot = slot + 1
        self.counts[generation][slot] += 1
        self.sums[generation] += took

    def collect(self) -> Iterable[Metric]:
        family = HistogramMetricFamily(
            "ct_gc_pause_seconds", "How long each garbage collection stopped this process, by generation (2 = full).",
            labels=["generation"],
        )
        for generation in (0, 1, 2):
            counts = self.counts[generation]
            cumulative, buckets = 0, []
            for bound, count in zip(GC_BUCKETS + (float("inf"),), counts):
                cumulative = cumulative + count
                buckets.append(("+Inf" if bound == float("inf") else str(bound), cumulative))
            family.add_metric([str(generation)], buckets, sum_value=self.sums[generation])
        yield family


GC_PAUSES = GcPauses()
REGISTRY.register(GC_PAUSES)
gc.callbacks.append(GC_PAUSES.callback)


# ---------------------------------------------------------------------------
# Counters the code already keeps, read at scrape time
# ---------------------------------------------------------------------------
class Reader(Collector):
    """Calls `read()` at every scrape; it returns ready-made metric families."""

    def __init__(self, read: Callable[[], Iterable[Metric]]):
        self.read = read

    def collect(self) -> Iterable[Metric]:
        try:
            return list(self.read())
        except Exception:  # noqa: BLE001 - a broken reader must never break /metrics
            logger.exception("Metrics: a reader failed")
            return []


_readers: dict[str, Reader] = {}


def register_reader(name: str, read: Callable[[], Iterable[Metric]]) -> None:
    """Register (or REPLACE) the reader called `name`: a new engine or hub replaces the old one."""
    unregister_reader(name)
    reader = Reader(read)
    REGISTRY.register(reader)
    _readers[name] = reader


def unregister_reader(name: str) -> None:
    """Remove a reader (the tests clean up after themselves)."""
    old = _readers.pop(name, None)
    if old is not None:
        REGISTRY.unregister(old)


def counter(name: str, documentation: str, values: dict[str, int | float], label: str) -> CounterMetricFamily:
    """A counter family with one label: {"applied": 10, "ignored_old": 2} -> ct_x_total{outcome="applied"} 10."""
    family = CounterMetricFamily(name, documentation, labels=[label])
    for value_label, value in values.items():
        family.add_metric([value_label], value)
    return family


def gauge(name: str, documentation: str, value: int | float) -> GaugeMetricFamily:
    return GaugeMetricFamily(name, documentation, value=value)


# ---------------------------------------------------------------------------
# Serving
# ---------------------------------------------------------------------------
def render() -> tuple[bytes, str]:
    """The API's GET /metrics: the text and its content type."""
    return generate_latest(REGISTRY), CONTENT_TYPE_LATEST


def start_metrics_server(port: int | None) -> None:
    """The ingester's and the worker's /metrics: a small HTTP server in a thread (no port = off)."""
    if port is None:
        return
    start_http_server(port, registry=REGISTRY)
    logger.info("Metrics on :%s/metrics", port)
