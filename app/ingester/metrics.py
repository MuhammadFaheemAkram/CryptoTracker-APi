"""
The ingester's metrics (Phase 8), read at scrape time from the counters the
engine already keeps (app/core/metrics.py says why). Served on METRICS_PORT
by both ingesters: the leader's numbers move, the standby says
ct_ingester_leader 0.

Counters start again at 0 when a process becomes leader (a new engine):
Prometheus's rate() treats a drop as a restart, so graphs stay right.
"""

from collections.abc import Iterator

from prometheus_client.core import CounterMetricFamily, Metric

from app.core import clock
from app.core.metrics import counter, gauge
from app.ingester.announcer import AlertAnnouncer
from app.market.freshness import is_stale


# The counters each feed already keeps for its log line ("Feeds: coinbase: 6
# connects, ..."), by attribute name. A feed without one simply skips it.
FEED_COUNTERS = (
    "connects", "disconnects", "tickers", "heartbeats", "repeats", "gaps", "recovered", "out_of_order",  # coinbase
    "polls", "failures",  # coingecko
)


def feed_events(feed) -> CounterMetricFamily:
    """
    ct_feed_events_total{feed, event} (Phase 8): the exchange connection's own
    story. Found in the chaos session: the Mac's internet flapped and the feed
    reconnected for minutes, visible only in a log line. Each reconnect also
    makes Coinbase replay every product's LAST trade with its true time, which
    shows up as a long tail in ct_feed_lag_seconds: this counter says why.
    """
    family = CounterMetricFamily("ct_feed_events", "What each market feed did: connects, trades, gaps, polls, ...", labels=["feed", "event"])
    parts = getattr(feed, "feeds", None) or [feed]  # a combined feed holds several
    for part in parts:
        for event in FEED_COUNTERS:
            count = getattr(part, event, None)
            if isinstance(count, int) and not isinstance(count, bool):
                family.add_metric([getattr(part, "name", "?"), event], count)
    return family


class IngesterMetrics:
    """Holds the CURRENT engine (None while standing by)."""

    def __init__(self, announcer: AlertAnnouncer | None = None):
        self.engine = None
        self.announcer = announcer

    def read(self) -> Iterator[Metric]:
        engine = self.engine
        yield gauge("ct_ingester_leader", "1 on the leading ingester, 0 on a standby.", 1 if engine is not None else 0)
        if self.announcer is not None:
            yield counter(
                "ct_alert_announcements", "After-flush announcements: notifications published, push jobs queued, failures.",
                {"published": self.announcer.published, "queued": self.announcer.queued, "failures": self.announcer.failures},
                "event",
            )
        if engine is None or engine.state is None:
            return
        state = engine.state
        yield gauge("ct_ingester_term", "The leader's fencing term (it grows at every takeover).", engine.term)
        yield gauge("ct_market_seq", "The last batch number published.", state.last_seq)
        yield CounterMetricFamily("ct_batches_published", "Batches written to Redis by this leader.", value=engine.batches_published)
        yield CounterMetricFamily("ct_candles_written", "Minute candles upserted by this leader.", value=engine.candles_written)
        yield counter(
            "ct_ticks", "What happened to each price from the feeds (Phase 3's filter).",
            {
                "applied": state.applied, "unchanged": state.unchanged, "refreshed": state.refreshed,
                "ignored_unknown": state.ignored_unknown, "ignored_bad_price": state.ignored_bad_price,
                "ignored_old": state.ignored_old, "ignored_future": state.ignored_future,
                "ignored_fallback": state.ignored_fallback, "ignored_repeat": state.ignored_repeat,
                "jump_held": state.jumps_held, "jump_confirmed": state.jumps_confirmed, "jump_rejected": state.jumps_rejected,
            },
            "outcome",
        )
        now = clock.utc_now()
        stale = 0
        for quote in list(state.quotes.values()):
            if is_stale(quote.source, quote.quoted_at, now):
                stale = stale + 1
        yield gauge("ct_market_quotes_stale", "Coins whose latest price is older than its freshness limit.", stale)
        yield gauge("ct_market_coins", "Coins in the market.", len(state.quotes))
        if engine.feed is not None:
            yield feed_events(engine.feed)
        watcher = engine.alerts
        if watcher is not None:
            yield counter(
                "ct_alerts", "The alert engine: prices checked, alerts fired / refused by the database / re-armed, stale prices skipped.",
                {
                    "checks": watcher.checks, "fired": watcher.fired, "refused": watcher.refused,
                    "rearmed": watcher.rearmed, "skipped_stale": watcher.skipped_stale,
                },
                "event",
            )
            yield gauge("ct_alerts_watched", "Alerts in the leader's in-memory book.", len(watcher.book))
