"""
Phase 8: the metrics (app/core/metrics.py). Prometheus reads them every 5 s;
these tests read the same registry directly. Histograms and counters are
process-wide and keep counting across tests, so every check is a DIFFERENCE
(before -> after), never an absolute value.
"""

import uuid
from datetime import timedelta
from decimal import Decimal

import pytest
from prometheus_client.core import GaugeMetricFamily

import app.worker as worker
from app.core.metrics import REGISTRY, register_reader, render, unregister_reader
from app.ingester.announcer import AlertAnnouncer
from app.ingester.engine import observe_feed_lag
from app.ingester.metrics import IngesterMetrics, feed_events
from app.market.coinbase_feed import CoinbaseFeed
from app.market.combined_feed import CombinedFeed
from app.market.polling_feed import PollingFeed
from app.market.state import LiveQuote
from app.stream.hub import QuoteHub, observe_batch_age
from app.worker import WorkerSettings, observed_job, push_alerts_job
from tests.conftest import API, FROZEN_NOW, TestSessionLocal, create_user
from tests.test_alerts import Rig, create
from tests.test_push import RecordingQueue, add_device, add_notification
from tests.test_stream_live import Phone, Publisher, StreamServer, quote


def value(name: str, **labels) -> float:
    """A sample's current value; 0 when it doesn't exist yet (a label never seen)."""
    found = REGISTRY.get_sample_value(name, labels)
    return 0.0 if found is None else found


@pytest.fixture(autouse=True)
def worker_uses_the_test_database(monkeypatch):
    monkeypatch.setattr(worker, "SessionLocal", TestSessionLocal)


@pytest.fixture
async def rig(make_lock, market, redis):
    lock = make_lock()
    await lock.acquire()
    return Rig(lock, redis)


@pytest.fixture
async def server(redis):
    publisher = Publisher(redis)
    await publisher.batch(quote("bitcoin", "100"), quote("ethereum", "100"))
    server = StreamServer()
    await server.start()
    server.publisher = publisher
    yield server
    await server.stop()


# ------------------------------------------------------------------ the API


async def test_metrics_is_prometheus_text_and_not_counted_as_traffic(client):
    before = value("ct_http_request_seconds_count", method="GET", route="/metrics", status="200")
    response = await client.get("/metrics")
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/plain; version=")
    assert "# TYPE ct_http_request_seconds histogram" in response.text
    await client.get("/metrics")
    assert value("ct_http_request_seconds_count", method="GET", route="/metrics", status="200") == before == 0


async def test_requests_are_labelled_by_route_template_never_by_their_path(user_client, market):
    created = await create(user_client, price="105")
    route = "/v1/me/alerts/{alert_id}"
    before = value("ct_http_request_seconds_count", method="GET", route=route, status="200")
    missing_before = value("ct_http_request_seconds_count", method="GET", route=route, status="404")
    unmatched_before = value("ct_http_request_seconds_count", method="GET", route="unmatched", status="404")

    assert (await user_client.get(f"{API}/me/alerts/{created['id']}")).status_code == 200
    assert (await user_client.get(f"{API}/me/alerts/{uuid.uuid4()}")).status_code == 404
    assert (await user_client.get("/wp-login.php")).status_code == 404

    assert value("ct_http_request_seconds_count", method="GET", route=route, status="200") == before + 1
    assert value("ct_http_request_seconds_count", method="GET", route=route, status="404") == missing_before + 1
    assert value("ct_http_request_seconds_count", method="GET", route="unmatched", status="404") == unmatched_before + 1
    text = render()[0].decode()
    assert created["id"] not in text and "wp-login" not in text  # one series per route, not per id


# ------------------------------------------------------------------ the ingester


async def test_the_ingester_reports_its_market_alerts_and_leadership(user_client, rig, redis, frozen_clock):
    metrics = IngesterMetrics(AlertAnnouncer(redis, RecordingQueue()))
    register_reader("test-ingester", metrics.read)
    try:
        assert value("ct_ingester_leader") == 0  # a standby: nothing else to say
        assert value("ct_market_seq") == 0
        await create(user_client, price="105")
        await rig.start()
        metrics.engine = rig.engine
        rig.watcher.announcer = metrics.announcer
        rig.price("bitcoin", "100")
        rig.price("bitcoin", "103")
        rig.price("bitcoin", "105.5")
        rig.price("bitcoin", "105.5")  # the same price again: "unchanged"
        rig.price("nonexistent-coin", "1")
        assert await rig.flush() == (1, 0)
        lag_before = value("ct_feed_lag_seconds_count", source="coinbase")
        await rig.engine.publish()
        assert value("ct_feed_lag_seconds_count", source="coinbase") > lag_before  # the batch's lag, observed on publish

        state = rig.engine.state
        assert value("ct_ingester_leader") == 1
        assert value("ct_ingester_term") == rig.engine.term
        assert value("ct_market_seq") == state.last_seq > 0
        assert value("ct_batches_published_total") == 1
        assert value("ct_market_coins") == len(state.quotes)
        assert value("ct_ticks_total", outcome="applied") == 3
        assert value("ct_ticks_total", outcome="unchanged") == 1
        assert value("ct_ticks_total", outcome="ignored_unknown") == 1
        assert value("ct_alerts_total", event="fired") == 1
        assert value("ct_alerts_total", event="checks") >= 3
        assert value("ct_alerts_watched") == 0  # the one alert fired: out of the book
        assert value("ct_alert_announcements_total", event="published") == 1
        assert value("ct_alert_announcements_total", event="queued") == 1

        # An hour later with no trade: the whole market is stale.
        stale_now = value("ct_market_quotes_stale")
        frozen_clock.instant = FROZEN_NOW + timedelta(hours=1)
        assert value("ct_market_quotes_stale") == len(state.quotes) > stale_now

        metrics.engine = None  # stepped down
        assert value("ct_ingester_leader") == 0
        assert REGISTRY.get_sample_value("ct_market_seq") is None
    finally:
        unregister_reader("test-ingester")


def test_every_feed_counter_of_the_real_feeds_is_exported():
    """A renamed attribute on a feed would silently vanish from the metrics: pinned on the real classes."""
    coinbase = CoinbaseFeed({"BTC-USD": "bitcoin"}, "wss://unused")
    coingecko = PollingFeed(["bitcoin"], fetch_prices=None, interval_seconds=60)
    coinbase.connects, coinbase.disconnects, coinbase.gaps = 6, 5, 1
    coingecko.polls, coingecko.failures = 14, 4
    family = feed_events(CombinedFeed([coinbase, coingecko]))
    found = {(sample.labels["feed"], sample.labels["event"]): sample.value for sample in family.samples}
    assert found[("coinbase", "connects")] == 6
    assert found[("coinbase", "disconnects")] == 5
    assert found[("coinbase", "gaps")] == 1
    assert found[("coingecko", "polls")] == 14 and found[("coingecko", "failures")] == 4
    assert len([key for key in found if key[0] == "coinbase"]) == 8  # every coinbase counter
    assert {key[1] for key in found if key[0] == "coingecko"} == {"polls", "failures"}


def test_feed_lag_counts_fresh_prices_and_leaves_out_stale_ones():
    def live(seconds_old: float, source: str = "coinbase") -> LiveQuote:
        moment = FROZEN_NOW - timedelta(seconds=seconds_old)
        return LiveQuote("bitcoin", Decimal("100"), 0.0, source, moment, moment)

    count_before = value("ct_feed_lag_seconds_count", source="coinbase")
    sum_before = value("ct_feed_lag_seconds_sum", source="coinbase")
    binance_before = value("ct_feed_lag_seconds_count", source="binance")
    # 0.25 s and 0.5 s late; an hour-old price is OLD (ct_market_quotes_stale), not late.
    observe_feed_lag([live(0.25), live(0.5), live(3600), live(0.1, "binance")], FROZEN_NOW)
    assert value("ct_feed_lag_seconds_count", source="coinbase") == count_before + 2
    assert value("ct_feed_lag_seconds_sum", source="coinbase") == pytest.approx(sum_before + 0.75)
    assert value("ct_feed_lag_seconds_count", source="binance") == binance_before + 1


# ------------------------------------------------------------------ the stream


def test_a_batchs_age_is_its_newest_price_and_a_heartbeat_has_none():
    count_before = value("ct_hub_batch_age_seconds_count")
    sum_before = value("ct_hub_batch_age_seconds_sum")
    observe_batch_age([
        {"coinId": "bitcoin", "updatedAt": "2026-12-13T12:00:29.200Z"},
        {"coinId": "ethereum", "updatedAt": "2026-12-13T12:00:29.750Z"},  # the newest: 0.25 s old
    ])
    observe_batch_age([])  # a heartbeat batch: nothing moved
    observe_batch_age([{"coinId": "x", "updatedAt": "not a time"}, "not a quote"])
    assert value("ct_hub_batch_age_seconds_count") == count_before + 1
    assert value("ct_hub_batch_age_seconds_sum") == pytest.approx(sum_before + 0.25)


async def test_a_phones_socket_is_counted_measured_and_its_close_reason_kept(server):
    batches_before = value("ct_hub_batch_age_seconds_count")
    sends_before = value("ct_stream_send_seconds_count")
    closed_before = value("ct_stream_closed_total", reason="client_closed")

    phone = await Phone.connect(server)
    await phone.expect("hello")
    await phone.subscribe(["bitcoin"], 1000)
    assert value("ct_stream_connections") == 1
    assert value("ct_stream_send_seconds_count") == sends_before + 2  # hello, snapshot
    await server.publisher.batch(quote("bitcoin", "101", seconds_old=0.25))
    await phone.expect("quotes")
    assert value("ct_hub_batch_age_seconds_count") == batches_before + 1
    assert value("ct_hub_events_total", event="batches") >= 1

    await phone.close()
    for _ in range(100):  # the server notices the close a moment later
        if value("ct_stream_connections") == 0:
            break
        await server.publisher.redis.ping()
    assert value("ct_stream_connections") == 0
    assert value("ct_stream_closed_total", reason="client_closed") == closed_before + 1


def test_a_new_hub_replaces_the_old_ones_numbers():
    first = QuoteHub()
    first.gaps = 7
    register_reader("test-hub", first.read_metrics)
    second = QuoteHub()
    register_reader("test-hub", second.read_metrics)  # no "duplicated timeseries" error
    try:
        assert value("ct_hub_events_total", event="gaps") == 0
    finally:
        unregister_reader("test-hub")


def test_a_broken_reader_never_breaks_the_scrape():
    def broken():
        raise RuntimeError("a bug in a reader")
        yield  # a generator, like the real readers

    register_reader("test-broken", broken)
    register_reader("test-fine", lambda: [GaugeMetricFamily("ct_test_fine", "still here", value=1)])
    try:
        text = render()[0].decode()
        assert "ct_test_fine 1.0" in text
    finally:
        unregister_reader("test-broken")
        unregister_reader("test-fine")


# ------------------------------------------------------------------ the worker


async def test_a_push_job_counts_its_outcomes_its_time_and_fcms_time(push_sender):
    sara = await create_user("sara@example.com")
    omar = await create_user("omar@example.com")
    await add_device(sara.id, "token-phone-aaaaaaaaaaaaaaaaaaaa")
    ids = [str(await add_notification(sara.id)), str(await add_notification(omar.id))]  # Omar has no phone
    before = {
        "sent": value("ct_pushes_total", outcome="sent"),
        "skipped": value("ct_pushes_total", outcome="skipped"),
        "job": value("ct_job_seconds_count", job="push_alerts_job"),
        "fcm": value("ct_fcm_send_seconds_count"),
    }
    await push_alerts_job({"push": push_sender}, ids)
    assert value("ct_pushes_total", outcome="sent") == before["sent"] + 1
    assert value("ct_pushes_total", outcome="skipped") == before["skipped"] + 1
    assert value("ct_job_seconds_count", job="push_alerts_job") == before["job"] + 1
    assert value("ct_fcm_send_seconds_count") == before["fcm"] + 1  # one call for the whole job


async def test_a_failing_job_is_counted_and_still_fails():
    @observed_job
    async def exploding_job(ctx: dict) -> None:
        raise RuntimeError("boom")

    before = value("ct_job_failures_total", job="exploding_job")
    with pytest.raises(RuntimeError):
        await exploding_job({})
    assert value("ct_job_failures_total", job="exploding_job") == before + 1
    assert value("ct_job_seconds_count", job="exploding_job") == 1


def test_every_worker_job_is_measured_and_keeps_its_name():
    """arq finds jobs by name, and the ingester queues "push_alerts_job" by name."""
    coroutines = list(WorkerSettings.functions)
    for job in WorkerSettings.cron_jobs:
        coroutines.append(job.coroutine)
    for coroutine in coroutines:
        assert hasattr(coroutine, "__wrapped__"), coroutine
        assert coroutine.__name__ == coroutine.__wrapped__.__name__
        assert coroutine.__qualname__ == coroutine.__wrapped__.__qualname__


# ------------------------------------------------------------------ Phase 8B: garbage collection


def test_every_garbage_collection_is_timed_by_generation():
    """ct_gc_pause_seconds: the 200 ms stops the load test found, visible in Prometheus."""
    import gc

    def count(generation: str) -> float:
        for line in render()[0].decode().splitlines():
            if line.startswith(f'ct_gc_pause_seconds_count{{generation="{generation}"}}'):
                return float(line.split()[-1])
        raise AssertionError("ct_gc_pause_seconds is missing")

    # Rendering /metrics allocates thousands of objects, enough for Python to
    # run a young collection BY ITSELF between two counts. Pause the automatic
    # collector; an explicit gc.collect() still runs (and reports) as usual.
    gc.disable()
    try:
        before = count("2")
        gc.collect()  # a full collection
        assert count("2") == before + 1
        young = count("0")
        gc.collect(0)
        assert count("0") == young + 1
    finally:
        gc.enable()


def test_gc_tuning_raises_the_young_threshold_and_freezes_the_startup_heap(monkeypatch):
    import gc

    from app.core.config import settings
    from app.core.gc_tuning import tune_gc

    original = gc.get_threshold()
    monkeypatch.setattr(settings, "gc_young_threshold", 20_000)
    monkeypatch.setattr(settings, "gc_freeze", True)
    try:
        tune_gc("test")
        assert gc.get_threshold() == (20_000, original[1], original[2])
        assert gc.get_freeze_count() > 10_000  # this process's modules, at least
    finally:
        gc.unfreeze()
        gc.set_threshold(*original)


def test_gc_tuning_is_off_unless_asked():
    import gc

    from app.core.gc_tuning import tune_gc

    original = gc.get_threshold()
    tune_gc("test")
    assert (gc.get_threshold(), gc.get_freeze_count()) == (original, 0)
