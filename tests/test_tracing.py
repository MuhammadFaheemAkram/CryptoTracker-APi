"""
Phase 8: OpenTelemetry tracing (app/core/tracing.py), with an in-memory
exporter instead of Jaeger: a REST request and its SQL, the one trace that
crosses three processes (an alert fires in the ingester -> its push job in
the worker -> FCM), what is never traced, and what a span must never hold
(a token, a password, an email, a query string, a push token, an alert's text).
"""

import json
import logging
import uuid

import pytest
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind, StatusCode
from opentelemetry.util.http import parse_excluded_urls
from sqlalchemy import select, text

import app.worker as worker
from app.core import tracing
from app.core.config import settings
from app.core.logging import JsonFormatter, RequestIdFilter
from app.ingester.announcer import PUSH_JOB, AlertAnnouncer
from app.main import app
from app.models import Notification
from tests.conftest import API, TEST_PASSWORD, TestSessionLocal, make_client, test_engine
from tests.test_alerts import Rig, create
from tests.test_push import add_device


@pytest.fixture
def spans():
    exporter = InMemorySpanExporter()
    tracing.setup_tracing("cryptotracker-test", [test_engine.sync_engine], exporter=exporter)
    tracing.instrument_app(app)
    yield exporter
    FastAPIInstrumentor.uninstrument_app(app)
    app.middleware_stack = None
    tracing.shutdown_tracing()


@pytest.fixture(autouse=True)
def worker_uses_the_test_database(monkeypatch):
    monkeypatch.setattr(worker, "SessionLocal", TestSessionLocal)


@pytest.fixture
async def rig(make_lock, market, redis, spans):
    """A leader whose connection is traced: instrumented BEFORE it connects, as __main__ does."""
    lock = make_lock()
    tracing.instrument_engines([lock.sql_engine])
    await lock.acquire()
    return Rig(lock, redis)


class KeywordQueue:
    """Stands in for arq's client, keeping keyword arguments too (trace_context)."""

    def __init__(self):
        self.jobs = []

    async def enqueue_job(self, name, *args, **kwargs):
        self.jobs.append((name, args, kwargs))


def trace_of(exporter, trace_id: int) -> list:
    return [span for span in exporter.get_finished_spans() if span.context.trace_id == trace_id]


def assert_all_under(found: list, children: list, root) -> None:
    """Walk up the parents: every child hangs, somewhere, under `root`."""
    by_id = {span.context.span_id: span for span in found}
    for child in children:
        node = child
        while node.parent is not None and node.parent.span_id in by_id:
            node = by_id[node.parent.span_id]
        assert node is root, child.name


def everything_recorded(exporter) -> str:
    parts = []
    for span in exporter.get_finished_spans():
        parts.append(span.name)
        parts.extend(str(value) for value in (span.attributes or {}).values())
        for event in span.events:
            parts.extend(str(value) for value in (event.attributes or {}).values())
    return "\n".join(parts)


async def hello_job(ctx: dict, name: str) -> str:
    async with TestSessionLocal() as db:
        await db.execute(text("SELECT 1"))
    return f"hello {name}"


async def failing_job(ctx: dict) -> None:
    raise RuntimeError("boom")


# ------------------------------------------------------------------ the API


async def test_a_request_is_one_trace_with_its_sql_and_its_id_in_the_response(user_client, market, spans):
    created = await create(user_client, price="105")
    spans.clear()
    response = await user_client.get(f"{API}/me/alerts/{created['id']}")
    assert response.status_code == 200
    found = trace_of(spans, int(response.headers["X-Trace-Id"], 16))
    [server] = [span for span in found if span.kind == SpanKind.SERVER]
    assert server.attributes["http.status_code"] == 200
    assert server.name == "GET /v1/me/alerts/{alert_id}"  # the template, never the id
    statements = [span for span in found if "db.statement" in (span.attributes or {})]
    assert any("price_alerts" in span.attributes["db.statement"] for span in statements)
    assert_all_under(found, statements, server)


async def test_no_span_holds_a_token_a_password_an_email_or_a_query_string(client, market, spans):
    async with make_client() as anonymous:
        registered = await anonymous.post(
            f"{API}/auth/register", json={"email": "sara.secret@example.com", "password": TEST_PASSWORD, "name": "Sara"},
        )
        assert registered.status_code == 201, registered.text
        login = await anonymous.post(f"{API}/auth/login", data={"username": "sara.secret@example.com", "password": TEST_PASSWORD})
    assert login.status_code == 200
    token = login.json()["access_token"]
    async with make_client({"Authorization": f"Bearer {token}"}) as sara:
        assert (await sara.get(f"{API}/me/portfolio/transactions", params={"coinId": "secret-coin-id"})).status_code in (200, 422)

    recorded = everything_recorded(spans)
    assert "users" in recorded  # the statements are there...
    for secret in ("sara.secret@example.com", "sara.secret%40example.com", TEST_PASSWORD, token, "secret-coin-id"):
        assert secret not in recorded, secret  # ...but no value that went into them, and no query string


async def test_health_metrics_and_the_stream_are_not_traced(client, spans):
    """Every few seconds forever, or one span an hour long: neither teaches anything."""
    excluded = parse_excluded_urls(tracing.NOT_TRACED_URLS)
    for url in ("http://api/health", "http://api/ready", "http://api/metrics", "http://api/v1/ws"):
        assert excluded.url_disabled(url), url
    for url in ("http://api/v1/market/coins", "http://api/v1/me/alerts", "http://api/v1/wsx"):
        assert not excluded.url_disabled(url), url
    assert (await client.get("/health")).status_code == 200
    assert (await client.get("/metrics")).status_code == 200
    assert spans.get_finished_spans() == ()


# ------------------------------------------------------------------ the trace across processes


async def test_an_alert_firing_is_one_trace_from_the_ingester_through_the_worker_to_fcm(user_client, rig, redis, spans, push_sender):
    """
    alerts.fire (ingester) -> its SQL, its PUBLISH, its queued job ->
    job push_alerts_job (worker, continuing the SAME trace) -> fcm.send.
    """
    me = (await user_client.get(f"{API}/me")).json()
    await add_device(uuid.UUID(me["id"]), "token-phone-secret-aaaaaaaaaaaaa")
    await create(user_client, price="105")
    queue = KeywordQueue()
    rig.watcher.announcer = AlertAnnouncer(redis, queue)
    await rig.start()
    spans.clear()
    rig.price("bitcoin", "100")
    rig.price("bitcoin", "103")
    rig.price("bitcoin", "105.5")
    assert await rig.flush() == (1, 0)

    [(name, args, kwargs)] = queue.jobs
    assert name == PUSH_JOB
    assert kwargs["trace_context"]["traceparent"].startswith("00-")
    await worker.push_alerts_job({"push": push_sender, "job_id": "push:1"}, *args, **kwargs)
    assert len(push_sender.sent) == 1

    [fire] = [span for span in spans.get_finished_spans() if span.name == "alerts.fire"]
    assert fire.parent is None  # a root, ALWAYS kept (the ratio doesn't apply)
    found = trace_of(spans, fire.context.trace_id)
    [job] = [span for span in found if span.name == "job push_alerts_job"]
    assert job.kind == SpanKind.CONSUMER
    assert job.parent.span_id == fire.context.span_id  # the worker continued the ingester's trace
    [fcm] = [span for span in found if span.name == "fcm.send"]
    assert fcm.attributes["push.messages"] == 1
    statements = " | ".join(span.attributes.get("db.statement", "") for span in found)
    assert "price_alerts" in statements and "notifications" in statements  # the fire statement
    assert "SENDING" in statements or "push_state" in statements  # the worker's claim
    assert any(span.name == "PUBLISH" for span in found)  # to every API's hub
    assert_all_under(found, [span for span in found if span is not fire], fire)

    async with TestSessionLocal() as session:
        [notification] = list(await session.scalars(select(Notification)))
    recorded = everything_recorded(spans)
    for secret in ("token-phone-secret-aaaaaaaaaaaaa", notification.title, notification.body, me["email"]):
        assert secret not in recorded, secret


async def test_a_push_job_without_a_trace_context_starts_its_own(push_sender, spans):
    """The sweeper's retries and a job queued while tracing was off: their own root."""
    await worker.push_alerts_job({"push": push_sender}, [])
    [job] = [span for span in spans.get_finished_spans() if span.kind == SpanKind.CONSUMER]
    assert job.parent is None


# ------------------------------------------------------------------ jobs and sampling


async def test_a_cron_job_is_its_own_trace_with_its_sql(spans):
    assert await tracing.traced_job(hello_job)({"job_id": "cron:hello:1", "job_try": 1}, "omar") == "hello omar"
    found = spans.get_finished_spans()
    [job] = [span for span in found if span.kind == SpanKind.CONSUMER]
    assert (job.name, job.parent) == ("job hello_job", None)
    assert job.attributes["messaging.message.id"] == "cron:hello:1"
    assert job.attributes["arq.result"] == "hello omar"
    [query] = [span for span in found if "SELECT 1" in span.attributes.get("db.statement", "")]
    assert query.parent.span_id == job.context.span_id


async def test_a_failing_job_is_an_error_span(spans):
    with pytest.raises(RuntimeError):
        await tracing.traced_job(failing_job)({"job_id": "fail:1"})
    [job] = spans.get_finished_spans()
    assert job.status.status_code == StatusCode.ERROR
    assert job.events[0].name == "exception"


async def test_lonely_database_calls_are_not_traced(spans):
    """A query outside any request or job (the lock check every second, pool pings): dropped."""
    async with test_engine.connect() as connection:
        await connection.execute(text("SELECT 1"))
    assert spans.get_finished_spans() == ()


async def test_an_unsampled_request_keeps_no_span_but_a_firing_is_always_kept(user_client, monkeypatch):
    """Ratio 0: the root says no and every child follows (never half a trace) - except alerts.fire."""
    monkeypatch.setattr(settings, "otel_sample_ratio", 0.0)
    exporter = InMemorySpanExporter()
    tracing.setup_tracing("cryptotracker-test", [test_engine.sync_engine], exporter=exporter)
    tracing.instrument_app(app)
    try:
        response = await user_client.get(f"{API}/me")
        assert response.status_code == 200
        assert exporter.get_finished_spans() == ()
        assert "X-Trace-Id" not in response.headers  # an id Jaeger will never have leads nowhere
        with tracing.span("alerts.fire"):
            async with TestSessionLocal() as db:
                await db.execute(text("SELECT 1"))
        assert sorted(span.name for span in exporter.get_finished_spans()) in (
            ["SELECT", "alerts.fire"], ["SELECT", "alerts.fire", "connect"],
        )
    finally:
        FastAPIInstrumentor.uninstrument_app(app)
        app.middleware_stack = None
        tracing.shutdown_tracing()


async def test_tracing_off_changes_nothing(user_client):
    assert tracing._provider is None
    assert tracing.trace_context() == {}
    assert await tracing.traced_job(hello_job)({}, "omar") == "hello omar"
    with tracing.span("alerts.fire"):
        pass
    response = await user_client.get(f"{API}/me")
    assert response.status_code == 200
    assert "X-Trace-Id" not in response.headers


async def test_a_log_line_inside_a_trace_carries_its_id(spans):
    """From a log line to its trace in Jaeger (LOG_JSON=true in Compose)."""
    record = logging.LogRecord("app.test", logging.INFO, __file__, 1, "inside", None, None)
    with tracing.span("alerts.fire"):
        RequestIdFilter().filter(record)
        trace_id = tracing.current_trace_id()
    line = json.loads(JsonFormatter().format(record))
    assert line["trace_id"] == trace_id is not None

    outside = logging.LogRecord("app.test", logging.INFO, __file__, 1, "outside", None, None)
    RequestIdFilter().filter(outside)
    assert "trace_id" not in json.loads(JsonFormatter().format(outside))
