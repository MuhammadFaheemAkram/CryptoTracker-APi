"""
Application settings, loaded from environment variables or the `.env` file.
(Carried over from FlagKit; settings for later phases arrive with them.)

Android analogy: BuildConfig / local.properties. Values that change per
environment (dev, test, production) live here, never hard-coded in the code.
"""

from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

# app/core/config.py -> go up 3 levels to reach the project root.
PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent


class Settings(BaseSettings):
    """Each attribute is read from the env variable with the same (upper-case) name."""

    app_name: str = "CryptoTracker API"
    app_version: str = "0.2.0"  # 0.<phase>.0: shown in /docs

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
    # Which MarketFeed the leader runs. Phase 2 has one: "simulated" (the
    # apps' random walk). Phase 3 adds "coinbase".
    market_feed: str = "simulated"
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

    # Logging: LOG_JSON=true for servers (one JSON object per line).
    log_level: str = "INFO"
    log_json: bool = False

    model_config = SettingsConfigDict(
        env_file=PROJECT_ROOT / ".env",
        env_file_encoding="utf-8",
    )


# One shared instance: `from app.core.config import settings`
settings = Settings()
