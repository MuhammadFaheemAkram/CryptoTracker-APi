"""
TRACING (Phase 8, from FlagKit, which had it from TrackLite and RoamReady):
OpenTelemetry, from a request or an alert to its SQL and Redis calls, in one
picture (Jaeger, http://localhost:16696 in Docker Compose).

    OTEL_ENABLED=true                                  (off by default; on in Docker Compose)
    OTEL_EXPORTER_ENDPOINT=http://localhost:4318       where the spans go (OTLP over HTTP)
    OTEL_SAMPLE_RATIO=0.1                              keep one trace in ten (1.0 = every one)

WHAT A TRACE IS
A TRACE is one unit of work; it's a tree of SPANS, each one timed step:

    GET /v1/me/portfolio                              14 ms   (cryptotracker-api, SERVER)
      ├─ SELECT ... FROM portfolio_transactions          3 ms   (SQLAlchemy, CLIENT)
      ├─ HGETALL ct:market:quotes                        0.3 ms (Redis)
      └─ SELECT ... FROM fx_rates                        1 ms

THE ONE THAT CROSSES THREE PROCESSES (CryptoTracker's own):

    alerts.fire                                       6 ms    (cryptotracker-ingester)
      │   alerts=1
      ├─ WITH f AS (...) UPDATE price_alerts ... INSERT INTO notifications   (the leader's connection)
      ├─ PUBLISH ct:alerts:fired                      (to every API's hub: the stream's `alert`)
      ├─ ZADD arq:queue ...                           (the push job, carrying this trace's id)
      └─ job push_alerts_job                          95 ms   (cryptotracker-worker, CONSUMER)
           ├─ UPDATE notifications ... SENDING          (the claim)
           ├─ SELECT ... FROM devices
           ├─ fcm.send                                85 ms   (Google's answer)
           └─ UPDATE notifications ... FROM unnest(...) (the record)

"An alert took 3 s to buzz" becomes "the job waited in the queue" or "FCM
took 2.8 s", instead of a guess. The trace id travels INSIDE the job's
arguments (`trace_context`, the W3C traceparent header as a dict): arq
knows nothing about tracing, so we carry it like any other argument.

Android analogy: Firebase Performance traces, but on the server, across
processes, and down to each SQL statement.

WHAT IS NOT TRACED / NEVER RECORDED
- /health, /ready, /metrics (every few seconds, forever) and GET /v1/ws (one
  span as long as a phone stays connected: an hour, by design).
- The price path (50 trades a second through the ingester): a span per tick
  would cost more than the tick. Its health is in the metrics instead
  (ct_feed_lag_seconds).
- Tokens (the Authorization header isn't recorded by the instrumentation),
  request bodies (a password, an alert), the query string (`?cursor=` is
  opaque but `?coinId=` and `?date=` aren't anyone's business: dropped, see
  drop_query_string) and SQL parameters (statements keep their $1
  placeholders). Redis commands keep their key; the arguments become "?".

SAMPLING: one trace in ten, decided once at the root; every child follows
(ParentBased), so a trace is never half-kept. Two exceptions at the root:
- `alerts.fire` is ALWAYS kept: firings are rare, and they're the trace
  you'll want when someone says "my alert was late".
- A CLIENT span with no parent (arq polling Redis twice a second, the
  leader's lock check every second, pool pings) is DROPPED: a Redis or SQL
  call only shows up as part of the work that made it.
"""

import contextlib
import functools
import logging
from collections.abc import Awaitable, Callable, Iterator, Sequence
from typing import Any

from opentelemetry import propagate, trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SimpleSpanProcessor, SpanExporter
from opentelemetry.sdk.trace.sampling import Decision, ParentBased, Sampler, SamplingResult, TraceIdRatioBased
from opentelemetry.trace import SpanKind
from sqlalchemy.engine import Engine

from app.core.config import settings

logger = logging.getLogger(__name__)

# Set by setup_tracing(); None = tracing is off and everything here is a no-op.
_provider: TracerProvider | None = None

# Not traced at all (a regex per entry, searched in the URL).
NOT_TRACED_URLS = "/health$,/ready$,/metrics$,/v1/ws$"
# Root spans kept whatever the ratio says.
ALWAYS_KEPT = frozenset({"alerts.fire"})


class CryptoTrackerSampler(Sampler):
    """
    Decides for ROOT spans only (ParentBased below handles children: they
    follow their parent's decision).
    """

    def __init__(self, ratio: float):
        self._ratio = TraceIdRatioBased(ratio)

    def should_sample(self, parent_context, trace_id, name, kind=None, attributes=None, links=None, trace_state=None):
        if name in ALWAYS_KEPT:
            return SamplingResult(Decision.RECORD_AND_SAMPLE, attributes)
        if kind == SpanKind.CLIENT:
            # A database or Redis call with nobody above it: arq's polling,
            # the lock check, pool pings.
            return SamplingResult(Decision.DROP)
        return self._ratio.should_sample(parent_context, trace_id, name, kind, attributes, links, trace_state)

    def get_description(self) -> str:
        return f"CryptoTrackerSampler({self._ratio.get_description()})"


def setup_tracing(service_name: str, engines: Sequence[Engine] = (), exporter: SpanExporter | None = None) -> TracerProvider | None:
    """
    Turns tracing on for this process, if OTEL_ENABLED or an exporter is
    given (the tests pass an in-memory one). Instruments the given SQLAlchemy
    engines (their .sync_engine) and every Redis client (arq's included).
    """
    global _provider
    if exporter is None and not settings.otel_enabled:
        return None
    from opentelemetry.instrumentation.redis import RedisInstrumentor

    provider = TracerProvider(
        resource=Resource.create({"service.name": service_name, "service.version": settings.app_version}),
        sampler=ParentBased(root=CryptoTrackerSampler(settings.otel_sample_ratio)),
    )
    if exporter is None:
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter

        # BATCH: spans go out every few seconds from a background thread; a
        # request never waits for Jaeger. Jaeger down: the queue (2,048 spans)
        # fills and new spans are DROPPED, the app keeps working.
        endpoint = settings.otel_exporter_endpoint.rstrip("/") + "/v1/traces"
        provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=endpoint)))
        logger.info("Tracing on: %s -> %s (sample ratio %s)", service_name, endpoint, settings.otel_sample_ratio)
    else:
        provider.add_span_processor(SimpleSpanProcessor(exporter))
    _provider = provider
    instrument_engines(engines)
    RedisInstrumentor().instrument(tracer_provider=provider)
    return provider


def instrument_engines(engines: Sequence[Engine]) -> None:
    """
    SQL spans for these engines (a no-op when tracing is off). The ingester
    calls it again for the engines it makes later (the leader's lock
    connection, the DDL pool).

    Two traps, both found writing tests/test_tracing.py:
    - An instrumentor is a SINGLETON: a second .instrument() call does
      nothing at all (no error). So the first call instruments every engine
      at once (engines=[...]) and later ones attach the library's per-engine
      EngineTracer directly.
    - SQLAlchemy decides when a connection OPENS whether it fires events:
      instrument an engine before its first connect(), or that connection's
      statements are never seen.
    """
    if _provider is None or len(engines) == 0:
        return
    from opentelemetry.instrumentation.sqlalchemy import SQLAlchemyInstrumentor
    from opentelemetry.instrumentation.sqlalchemy.engine import EngineTracer
    from opentelemetry.metrics import get_meter

    instrumentor = SQLAlchemyInstrumentor()
    if not instrumentor.is_instrumented_by_opentelemetry:
        # skip_dep_check: the instrumentation declares "sqlalchemy < 2.1" and,
        # without this, instruments NOTHING (one log line, easy to miss:
        # RoamReady's finding). It only uses engine events unchanged in 2.1;
        # tests/test_tracing.py checks the SQL spans really appear.
        instrumentor.instrument(engines=list(engines), tracer_provider=_provider, skip_dep_check=True)
        return
    tracer = _provider.get_tracer("opentelemetry.instrumentation.sqlalchemy")
    # Connection-pool metrics aren't ours to collect (no meter provider: a no-op counter).
    usage = get_meter("cryptotracker").create_up_down_counter("db.client.connections.usage")
    for engine in engines:
        EngineTracer(tracer, engine, usage)  # uninstrument() removes these too


def drop_query_string(span, scope: dict) -> None:
    """The URL without its query string (the request log leaves it out too: middleware.py)."""
    if span is None or not span.is_recording():
        return
    host = dict(scope.get("headers") or []).get(b"host", b"").decode("latin1")
    span.set_attribute("http.url", f"{scope.get('scheme', 'http')}://{host}{scope.get('path', '')}")


def instrument_app(app) -> None:
    """A SERVER span per request (not NOT_TRACED_URLS), no query string, no "http send" noise."""
    if _provider is None:
        return
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

    FastAPIInstrumentor.instrument_app(
        app,
        tracer_provider=_provider,
        excluded_urls=NOT_TRACED_URLS,
        server_request_hook=drop_query_string,
        exclude_spans=["send", "receive"],
    )
    # Starlette builds its middleware stack on the first request; an app
    # that already served requests (the tests) must rebuild it.
    app.middleware_stack = None


def shutdown_tracing() -> None:
    """At process exit: send the spans still waiting, then stop. Also undoes the instrumentation."""
    global _provider
    if _provider is None:
        return
    from opentelemetry.instrumentation.redis import RedisInstrumentor
    from opentelemetry.instrumentation.sqlalchemy import SQLAlchemyInstrumentor

    SQLAlchemyInstrumentor().uninstrument()
    RedisInstrumentor().uninstrument()
    _provider.shutdown()
    _provider = None


@contextlib.contextmanager
def span(name: str, attributes: dict[str, Any] | None = None) -> Iterator[None]:
    """
    A span of our own around a step (`alerts.fire`, `fcm.send`): a child of
    whatever runs now, or a root. A no-op when tracing is off. An exception
    is recorded on the span and re-raised.
    """
    if _provider is None:
        yield
        return
    with _provider.get_tracer("cryptotracker").start_as_current_span(name, attributes=attributes or {}):
        yield


def trace_context() -> dict[str, str]:
    """
    The current trace as W3C headers ({"traceparent": "00-<trace>-<span>-01"}),
    to send along with a job. Empty when tracing is off or nothing runs.
    """
    if _provider is None:
        return {}
    carrier: dict[str, str] = {}
    propagate.inject(carrier)
    return carrier


def current_trace_id() -> str | None:
    """The 32-hex-digit trace id, or None (no span, or a trace the sampler didn't keep)."""
    context = trace.get_current_span().get_span_context()
    if not context.is_valid or not context.trace_flags.sampled:
        return None
    return format(context.trace_id, "032x")


def traced_job(function: Callable[..., Awaitable[Any]]) -> Callable[..., Awaitable[Any]]:
    """
    Wraps an arq job: one CONSUMER span per run. A job queued with
    `trace_context=` (the push job, from the ingester) continues that trace;
    a cron run starts its own. functools.wraps keeps the name: arq registers
    jobs by it.
    """

    @functools.wraps(function)
    async def run(ctx: dict, *args: Any, **kwargs: Any) -> Any:
        if _provider is None:
            return await function(ctx, *args, **kwargs)
        parent = propagate.extract(kwargs.get("trace_context") or {})
        attributes = {
            "messaging.system": "arq",
            "messaging.operation.type": "process",
            "messaging.message.id": str(ctx.get("job_id", "-")),
            "arq.job_try": int(ctx.get("job_try") or 1),
        }
        tracer = _provider.get_tracer("cryptotracker.jobs")
        with tracer.start_as_current_span(
            f"job {function.__name__}", context=parent, kind=SpanKind.CONSUMER, attributes=attributes,
        ) as job_span:
            result = await function(ctx, *args, **kwargs)
            if result is not None:
                job_span.set_attribute("arq.result", str(result)[:200])
            return result

    return run
