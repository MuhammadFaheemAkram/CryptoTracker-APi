"""
Application settings, loaded from environment variables or the `.env` file.
(Carried over from FlagKit; settings for later phases arrive with them.)

Android analogy: BuildConfig / local.properties. Values that change per
environment (dev, test, production) live here, never hard-coded in the code.
"""

from datetime import date
from pathlib import Path

from typing import Literal

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

# app/core/config.py -> go up 3 levels to reach the project root.
PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent


class Settings(BaseSettings):
    """Each attribute is read from the env variable with the same (upper-case) name."""

    app_name: str = "CryptoTracker API"
    app_version: str = "0.8.0"  # 0.<phase>.0: shown in /docs

    # Log every SQL statement. Turn on while learning to SEE what the ORM sends.
    sql_echo: bool = False

    # Required (no default): the app refuses to start without it.
    # postgresql+asyncpg://... = PostgreSQL through the ASYNC driver.
    database_url: str

    # Only needed by the test suite.
    test_database_url: str | None = None

    # Connection pool: in an async app, THE limit on concurrent database work
    # (see app/core/database.py).
    db_pool_size: int = 10
    db_max_overflow: int = 10
    # How long a request may WAIT for a free connection before giving up (503).
    db_pool_timeout_seconds: float = 10

    # ONE API SURFACE, under /v1 (docs/ROADMAP.md, "Public market, private data"):
    #   /v1/market/...   public market data: no login, cacheable
    #   /v1/auth/...     sign up, log in, refresh, log out
    #   /v1/me...        YOUR data (from Phase 6: watchlist, portfolio, alerts)
    # Unlike FlagKit there is no dashboard: the two apps are the only clients.
    api_v1_prefix: str = "/v1"

    # --- Authentication (as in every earlier project) -----------------------
    # Signs the access tokens. Required, at least 32 characters.
    jwt_secret_key: str = Field(min_length=32)
    jwt_algorithm: str = "HS256"
    access_token_expire_minutes: int = 60
    refresh_token_expire_days: int = 30

    # How many Argon2 hashes may run at the same time (Evently Phase 2's
    # measurement: about CPU cores / 4).
    password_hash_concurrency: int = Field(default=2, ge=1)

    # Used by scripts/seed_demo_data.py: the demo account logs in with it.
    demo_user_password: str | None = None

    # --- Rate limits for sign-up and login, requests per minute -------------
    rate_limit_enabled: bool = True
    login_limit_per_ip_per_minute: int = Field(default=20, ge=1)
    login_limit_per_email_per_minute: int = Field(default=5, ge=1)
    register_limit_per_ip_per_minute: int = Field(default=10, ge=1)

    # --- Market data (Phase 1) ---------------------------------------------
    # GET /v1/market/... answers carry `Cache-Control: public, max-age=N`.
    # PUBLIC: the market is the same for everyone, so a proxy or CDN may keep
    # one copy for all phones (Phase 8 measures nginx doing exactly that).
    # N is small on purpose: from Phase 2 the prices in that list move every
    # second, and a phone that opens the app must not see a minute-old price
    # before the live stream (Phase 4) takes over.
    market_cache_seconds: int = Field(default=5, ge=0, le=300)
    # GET /v1/market/quotes is the live snapshot itself: a shorter max-age.
    market_quotes_cache_seconds: int = Field(default=1, ge=0, le=60)
    # How long an API process keeps the catalogue (names, ranks, supply) in
    # memory before reading it again. It changes every few minutes at most
    # (Phase 3's refresher), while prices come from Redis on every request.
    # The tests set 0 (read every time) unless they test the cache itself.
    catalogue_cache_seconds: float = Field(default=10, ge=0, le=300)

    # --- Redis (Phase 2) ----------------------------------------------------
    # Database 1 for the dev server (the tests use 3). Holds the live market
    # snapshot and its pub/sub channel. NOT the truth: PostgreSQL is (the
    # ingester writes quotes_latest every few seconds), so the API falls back
    # to it when Redis is down.
    redis_url: str = "redis://localhost:6379/1"

    # --- The ingester (Phase 2): python -m app.ingester -----------------------
    # Which market the leader runs:
    #   "simulated"  the apps' random walk (Phase 2): offline, reproducible,
    #                the tests' default
    #   "live"       real prices (Phase 3): Coinbase's WebSocket for every coin
    #                it lists, CoinGecko polled for the rest (and as the
    #                fallback for all of them)
    market_feed: Literal["simulated", "live"] = "simulated"
    # The simulated market moves every coin once per step (the apps' tick).
    # 1000 = the apps' "standard" speed; the measurements use 5-10.
    sim_step_ms: int = Field(default=1000, ge=5, le=60_000)
    # A fixed seed makes the walk reproducible (tests, demos). None = random.
    sim_seed: int | None = None
    # How often the leader sends what moved (to Redis and the pub/sub
    # channel). Ticks in between are CONFLATED: only each coin's latest price
    # is sent, like a StateFlow that a slow collector reads.
    publish_interval_ms: int = Field(default=250, ge=10, le=10_000)
    # How often the leader writes the moved prices to quotes_latest.
    persist_interval_seconds: float = Field(default=5, ge=0.1, le=300)
    # A standby waits (blocked inside PostgreSQL) at most this long before
    # checking its own connection and waiting again. Takeover itself is
    # immediate: PostgreSQL wakes the waiter the moment the lock is free.
    lock_wait_seconds: float = Field(default=5, ge=0.1, le=60)
    # How often the leader proves its lock connection is still alive.
    lock_check_seconds: float = Field(default=1, ge=0.1, le=60)
    # /ready says "live" while the last heartbeat is at most this old.
    market_live_seconds: float = Field(default=5, ge=1, le=300)
    # How often the leader re-reads the catalogue and coin_sources: a coin
    # the worker listed, or a source it found (a rename), joins the live
    # market within this time, without restarting anything.
    catalogue_check_seconds: float = Field(default=60, ge=1, le=3600)

    # --- Real market data (Phase 3) -------------------------------------------
    # Every outgoing HTTP request says who we are (Coinbase refuses requests
    # without a User-Agent). A product name, never a person's details.
    http_user_agent: str = "cryptotracker-api/0.3"

    # Coinbase Exchange's PUBLIC market data: no account, no key.
    coinbase_ws_url: str = "wss://ws-feed.exchange.coinbase.com"
    coinbase_rest_url: str = "https://api.exchange.coinbase.com"
    # Coinbase sends a heartbeat per product every second. A connection that
    # says NOTHING for this long is dead even if TCP hasn't noticed (a
    # half-open socket can look "connected" for minutes): close, reconnect.
    coinbase_silence_seconds: float = Field(default=5, ge=0.05, le=120)
    # Reconnect backoff: random between 0 and min(max, min * 2^attempt)
    # ("full jitter"), so a thousand servers that lost Coinbase at the same
    # moment don't all come back at the same moment.
    reconnect_min_seconds: float = Field(default=0.5, ge=0.001, le=60)
    reconnect_max_seconds: float = Field(default=30, ge=0.01, le=600)

    # CoinGecko: the catalogue (every 5 min) and the polled prices (every
    # 60 s). The free "Demo" key is optional: without it the same public API
    # answers by IP, with a lower limit. You create the key yourself
    # (coingecko.com/en/developers/dashboard) and put it in .env, never in git.
    coingecko_base_url: str = "https://api.coingecko.com/api/v3"
    coingecko_api_key: SecretStr | None = None
    # Our budget, shared by EVERY process that calls CoinGecko (a token
    # bucket in Redis): the limit is per key / per IP, not per process. Our
    # own schedule needs ~1.2 calls a minute; this is the guard against a
    # bug or a retry loop, well under the Demo plan's 100 (and keyless use).
    coingecko_calls_per_minute: int = Field(default=10, ge=1, le=500)
    # How often the poller asks CoinGecko for every coin's price (one call).
    # CoinGecko itself caches these answers for 60 s, so asking more often
    # would only return the same numbers.
    poll_interval_seconds: float = Field(default=60, ge=0.05, le=3600)
    # The catalogue refresh (worker, cron): every N minutes.
    catalogue_refresh_minutes: int = Field(default=5, ge=1, le=60)

    # A quote is STALE (the API says so) when it is older than this, by
    # source. Coinbase confirms every price every second (heartbeats), so 60 s
    # without news means the feed is broken; CoinGecko's own data is up to
    # ~60 s old and we ask every 60 s, so its quotes get 180 s.
    quote_stale_seconds: float = Field(default=60, ge=1, le=86_400)
    polled_quote_stale_seconds: float = Field(default=180, ge=1, le=86_400)

    # --- The live stream to the apps: GET /v1/ws (Phase 4, docs/STREAM_PROTOCOL.md) ---
    # The paces a phone may ask for: the apps' tick setting (1 s / 2 s / 5 s;
    # "Paused" is an unsubscribe, not a pace).
    stream_throttle_options_ms: list[int] = [1000, 2000, 5000]
    # Nothing sent for this long: a small heartbeat, so the phone knows the
    # connection is alive even when its coins don't move.
    stream_heartbeat_seconds: float = Field(default=15, gt=0, le=300)
    # A send that can't finish in this time (the phone stopped reading and
    # every buffer on the way is full): the phone is closed as a slow consumer.
    stream_send_timeout_seconds: float = Field(default=10, gt=0, le=120)
    # A connection lives at most this long (spread by -10 %..0), then is asked
    # to reconnect: keeps load balanced across API processes after a deploy.
    stream_max_seconds: float = Field(default=3600, gt=0)
    # The random reconnect delay sent with "closing" (drain, server full).
    stream_reconnect_min_ms: int = Field(default=1000, ge=0)
    stream_reconnect_max_ms: int = Field(default=10_000, ge=0)
    # On SIGTERM: how long to wait for every phone's "closing" to go out
    # before uvicorn's own shutdown starts (it would cut them itself).
    stream_drain_seconds: float = Field(default=5, ge=0, le=60)
    # Limits: sockets per process and per client IP (a carrier's NAT puts many
    # phones behind one IP, so not too low), and what a phone may send.
    stream_max_connections: int = Field(default=10_000, ge=1)
    stream_max_connections_per_ip: int = Field(default=50, ge=1)
    stream_max_message_bytes: int = Field(default=4096, ge=64)
    stream_messages_burst: int = Field(default=20, ge=1)
    stream_messages_per_second: float = Field(default=1.0, gt=0)
    stream_max_coins: int = Field(default=250, ge=1)

    # --- Candles and charts (Phase 5, app/market/candles.py) ---
    # Minute candles are kept this many days (daily partitions; older ones
    # are dropped by the worker). Charts of 7 days and more read hours and
    # days, which are kept forever (a few hundred thousand small rows).
    candle_minute_retention_days: int = Field(default=14, ge=2, le=90)
    # Daily partitions created ahead of time (an INSERT into a day with no
    # partition fails, and the leader would step down).
    candle_partition_days_ahead: int = Field(default=3, ge=1, le=30)
    # History from the exchanges (Coinbase's REST candles, CoinGecko's market
    # chart): None = only with the real market (MARKET_FEED=live). The
    # simulated market's prices aren't today's, so real history in front of
    # them would draw a cliff.
    candle_backfill: bool | None = None
    # How far back the first run fetches each resolution.
    candle_backfill_minutes_hours: int = Field(default=24, ge=1, le=24 * 14)
    candle_backfill_hours_days: int = Field(default=31, ge=1, le=365)
    # Coinbase's public REST limit is ~10 requests/s per IP: we stay at half,
    # shared by every process through Redis (as CoinGecko's budget).
    coinbase_rest_calls_per_minute: int = Field(default=300, ge=1, le=600)
    # One sync run's time budget: a long catch-up continues at the next run.
    candle_sync_budget_seconds: float = Field(default=90, ge=1, le=600)
    # Coins synced at the same time: Coinbase answers a candles call in 2-4 s.
    candle_sync_concurrency: int = Field(default=4, ge=1, le=16)
    # How long after a bucket ends before a chart shows it: the ingester
    # writes minutes every persist_interval_seconds; the worker rolls up
    # hours and days every minute.
    chart_minute_grace_seconds: float = Field(default=8, ge=0, le=120)
    chart_rollup_grace_seconds: float = Field(default=20, ge=0, le=600)
    # Cache-Control max-age of a chart, at most (Redis keeps it until the
    # next candle closes; a phone revalidates with its ETag after this).
    chart_max_age_seconds: int = Field(default=60, ge=0, le=3600)

    # --- Your data (Phase 6A) ---
    # Coins in one watchlist, at most (the catalogue has 32 today; a limit
    # keeps one account from growing a list without end).
    watchlist_max_items: int = Field(default=200, ge=1, le=10_000)
    # FX: the ECB's reference rates through Frankfurter (free, no key). The
    # worker asks every hour for the days it doesn't have yet.
    fx_base_url: str = "https://api.frankfurter.dev/v1"
    # The first run loads history from here: Bitcoin's first trades were in
    # July 2010, so no transaction (Phase 6B) can be older.
    fx_history_start: date = date(2010, 7, 1)
    # The newest rate is "stale" after this many days: Friday's rate is
    # normal on Monday morning (3 days), a 4-day Easter weekend is too; more
    # means the worker can't reach the source.
    fx_stale_days: int = Field(default=5, ge=1, le=30)

    # --- Phase 6B: the portfolio ledger ----------------------------------------
    # The most transactions one person can keep (deleted ones don't count).
    # A heavy trader enters a few hundred a year; the limit keeps one
    # account's replay (all its rows, every GET /me/portfolio) bounded.
    portfolio_max_transactions: int = Field(default=10_000, ge=1, le=1_000_000)
    # How far ahead of our clock a transaction's time may be: phone clocks drift.
    portfolio_clock_skew_seconds: int = Field(default=300, ge=0, le=3600)
    # How many days back the worker looks for transactions whose FX rate was
    # provisional (entered before the ECB published that day's rate).
    portfolio_refix_days: int = Field(default=14, ge=1, le=60)

    # --- Phase 7A: price alerts (app/ingester/alerts.py) -------------------------
    # Alerts per person (any status). A phone's alert list, not a trading bot.
    alerts_max_per_user: int = Field(default=50, ge=1, le=1_000)
    # The leader writes what prices fired this often (one statement per moment).
    alert_interval_ms: int = Field(default=250, ge=10, le=5_000)
    # ... looks for alerts the API changed this often (one indexed query) ...
    alert_sync_seconds: float = Field(default=1.0, gt=0, le=60)
    # ... and reloads the whole book this often (removes deleted alerts it still holds).
    alert_reload_seconds: float = Field(default=600.0, gt=0)

    # --- Phase 7B: push (app/core/push.py, app/services/push_delivery.py) ---------
    # fcm: Firebase Cloud Messaging with the service-account key below (kept in
    # secrets/, never in git). log (the default): every push goes to the log,
    # nothing leaves the machine; development without a Firebase project.
    push_provider: Literal["log", "fcm"] = "log"
    firebase_credentials_file: str | None = None
    # A price alert not pushed within this long isn't pushed (EXPIRED): "Bitcoin
    # above $65,000" twenty minutes late, after it fell back, misleads.
    push_expiry_seconds: float = Field(default=600, ge=10, le=86_400)
    # How long FCM keeps trying a phone that's offline (its own queue).
    push_ttl_seconds: int = Field(default=3600, ge=0, le=2_419_200)
    # Attempts per notification (temporary FCM errors), then FAILED.
    push_max_attempts: int = Field(default=5, ge=1, le=20)
    # A worker's claim on a row it's sending; then the sweeper may take it again.
    push_lease_seconds: float = Field(default=60, ge=5, le=3600)
    # The sweeper takes a PENDING row this long after it was made (the job the
    # ingester queues normally takes it within a second).
    push_sweep_after_seconds: float = Field(default=5, ge=0, le=600)
    # More alerts than this for one person in one delivery become ONE summary
    # push ("3 price alerts"): a crash firing 8 alerts mustn't buzz 8 times.
    push_summary_above: int = Field(default=1, ge=1, le=20)
    # Installations not seen (PUT /me/devices) for this long are removed.
    device_stale_days: int = Field(default=60, ge=1, le=3650)

    # Logging: LOG_JSON=true for servers (one JSON object per line).
    log_level: str = "INFO"
    log_json: bool = False
    # Phase 8: where the ingester and the worker serve /metrics (a small HTTP
    # server in a thread). None = no server (development, the tests); 9101 in
    # Docker Compose. The API serves GET /metrics on its own port instead.
    metrics_port: int | None = Field(default=None, ge=1, le=65535)
    # Phase 8B: the garbage collector (app/core/gc_tuning.py). Off here and in
    # the tests; Docker Compose freezes the startup heap and raises the
    # young-generation threshold (None = Python's own 2,000).
    gc_freeze: bool = False
    gc_young_threshold: int | None = Field(default=None, ge=100, le=1_000_000)
    # Phase 8: OpenTelemetry tracing (app/core/tracing.py). Off by default;
    # Docker Compose turns it on with one trace in ten.
    otel_enabled: bool = False
    otel_exporter_endpoint: str = "http://localhost:4318"
    otel_sample_ratio: float = Field(default=1.0, ge=0, le=1)
    # Phase 8: read only by docker-compose.yml (its own PostgreSQL), never by
    # the app. Declared so .env's strict check (extra="forbid": a typo in a
    # name is an error, not a silently ignored setting) accepts it, and a
    # SecretStr so an error message can never print it.
    postgres_password: SecretStr | None = None

    model_config = SettingsConfigDict(
        env_file=PROJECT_ROOT / ".env",
        env_file_encoding="utf-8",
    )


# One shared instance: `from app.core.config import settings`
settings = Settings()
