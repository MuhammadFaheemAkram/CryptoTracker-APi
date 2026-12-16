"""
Shared test setup (pytest fixtures), carried over from FlagKit.

  - a SEPARATE test database (TEST_DATABASE_URL), never your real data
  - tables created once from the models, emptied after every test
  - the app's get_db dependency swapped for one using the test database
  - httpx.AsyncClient sends requests straight into the app on the TEST's
    event loop, so tests can fire requests AT THE SAME TIME (asyncio.gather)
  - `frozen_clock`: every test runs at 2026-12-13 12:00:30 UTC unless it
    moves the clock (frozen_clock.set("...")); the rate limiter and the
    seed's quote time read the same clock

  - Redis database 3 (the dev server uses 1), emptied after every test, and
    the API's market view forgotten: no test sees another's market
  - catalogue_cache_seconds = 0: every request re-reads the catalogue
    (tests that check the cache itself turn it back on)

Clients:
  client          anonymous (the market needs nothing more)
  user_client     sara@example.com, logged in

Fixtures:
  market          the seed's 32 coins loaded into the test database
  redis           the test Redis client
  redis_down      Redis unreachable for the rest of the test
"""

import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker

import app.core.clock as clock_module
from app.core.config import settings
from app.core.database import create_db_engine, get_db
from app.core.redis_client import close_redis, get_redis
from app.core.security import hash_password
from app.main import app
from app.models import Base, User
from app.services.candle_partitions import create_missing_partitions
from app.services.market_seed import seed_market
from app.services.market_view import market_view

if settings.test_database_url is None:
    raise RuntimeError("Set TEST_DATABASE_URL in .env before running the tests.")

# Redis database 3 for the tests (1 is the dev server's), set BEFORE anything
# creates a Redis client (app/core/redis_client.py reads the URL on first use).
TEST_REDIS_URL = "redis://localhost:6379/3"
settings.redis_url = TEST_REDIS_URL
settings.catalogue_cache_seconds = 0
settings.push_provider = "log"  # never real FCM from a test, whatever .env says (Phase 7B)

test_engine = create_db_engine(settings.test_database_url)
TestSessionLocal = async_sessionmaker(bind=test_engine, autoflush=False, expire_on_commit=False)

TEST_PASSWORD = "a-long-test-password"
_test_password_hash: str | None = None

API = "/v1"
FROZEN_NOW = datetime(2026, 12, 13, 12, 0, 30, tzinfo=UTC)


def test_partition_days() -> list:
    """The frozen clock's day, 20 days back and 5 ahead; and today's real date (live-server tests)."""
    days = set()
    for offset in range(-20, 6):
        days.add(FROZEN_NOW.date() + timedelta(days=offset))
    today = datetime.now(UTC).date()
    for offset in range(-2, 3):
        days.add(today + timedelta(days=offset))
    return sorted(days)


async def shared_password_hash() -> str:
    """One Argon2 hash for every test user (hashing costs ~40 ms each)."""
    global _test_password_hash
    if _test_password_hash is None:
        _test_password_hash = await hash_password(TEST_PASSWORD)
    return _test_password_hash


@pytest.fixture(scope="session", autouse=True)
async def create_test_tables():
    """Once per test run: fresh tables built from the models (sync DDL via run_sync)."""
    async with test_engine.begin() as connection:
        await connection.run_sync(Base.metadata.drop_all)
        await connection.run_sync(Base.metadata.create_all)
    # Phase 5: the minute candles' daily partitions around the frozen clock
    # (the migration and create_all make none: app/services/candle_partitions.py).
    async with TestSessionLocal() as session:
        await create_missing_partitions(session, test_partition_days())
        await session.commit()
    yield
    async with test_engine.begin() as connection:
        await connection.run_sync(Base.metadata.drop_all)
    await test_engine.dispose()


class FrozenClock:
    """Replaces app.core.clock.utc_now with a fixed instant that a test can move."""

    def __init__(self, instant: datetime):
        self.instant = instant

    def set(self, iso: str) -> None:
        self.instant = datetime.fromisoformat(iso)
        assert self.instant.tzinfo is not None, "give the instant an offset or Z"

    def now(self) -> datetime:
        return self.instant


@pytest.fixture(autouse=True)
def frozen_clock(monkeypatch) -> FrozenClock:
    """30 seconds into a minute: the rate limiter's window never flips during a test."""
    frozen = FrozenClock(FROZEN_NOW)
    monkeypatch.setattr(clock_module, "utc_now", frozen.now)
    return frozen


@pytest.fixture(autouse=True)
async def clean_tables():
    """
    Around every test: remove all rows, empty the test Redis, forget the market
    view. Redis is emptied BEFORE the test too: a test that failed while
    ingesters were running may have left them writing after its cleanup.
    """
    market_view.forget()
    await get_redis().flushdb()
    yield
    async with test_engine.begin() as connection:
        await connection.execute(
            text(
                "TRUNCATE users, refresh_tokens, rate_limit_counters, coins, quotes_latest, coin_sources, "
                "candles_1m, candles_1h, candles_1d, candle_sync, fx_rates RESTART IDENTITY CASCADE"
            )
        )
    await get_redis().flushdb()
    await close_redis()  # each test's event loop gets its own connections
    market_view.forget()


@pytest.fixture
async def redis():
    """The test Redis (database 3), the same client the app uses."""
    return get_redis()


@pytest.fixture
async def redis_down(monkeypatch):
    """Redis unreachable (a closed port) for the rest of the test."""
    await close_redis()
    monkeypatch.setattr(settings, "redis_url", "redis://127.0.0.1:1/3")
    yield
    await close_redis()  # the next get_redis() connects to the real test database again


async def override_get_db():
    """Same as app.core.database.get_db, but connected to the TEST database."""
    async with TestSessionLocal() as session:
        yield session


def make_client(headers: dict | None = None) -> AsyncClient:
    """
    Calls the app in memory. raise_app_exceptions=False: when the app crashes,
    give us the 500 response (as a real client would get).
    """
    transport = ASGITransport(app=app, raise_app_exceptions=False)
    return AsyncClient(transport=transport, base_url="http://test", headers=headers)


@pytest.fixture
async def client():
    app.dependency_overrides[get_db] = override_get_db
    async with make_client() as test_client:
        yield test_client
    app.dependency_overrides.clear()


async def create_user(email: str, name: str = "Test User") -> User:
    """Insert a user directly, with TEST_PASSWORD."""
    async with TestSessionLocal() as session:
        user = User(email=email, name=name, hashed_password=await shared_password_hash())
        session.add(user)
        await session.commit()
        return user


async def login(client: AsyncClient, email: str, installation_id: str | None = None) -> dict:
    """Log in through the API; returns the token response. Phase 7B: optionally on an app installation."""
    headers = None
    if installation_id is not None:
        headers = {"X-Installation-ID": installation_id}
    response = await client.post(f"{API}/auth/login", data={"username": email, "password": TEST_PASSWORD}, headers=headers)
    assert response.status_code == 200, response.text
    return response.json()


def bearer(tokens: dict) -> dict:
    return {"Authorization": f"Bearer {tokens['access_token']}"}


class FakePushSender:
    """
    Stands in for FCM (Phase 7B). Records every message; `dead_tokens`
    answer UNREGISTERED, `temporarily_down = True` makes every send a
    retryable failure, and `crash = True` makes send() raise (FCM unreachable).
    """

    def __init__(self):
        self.sent: list = []
        self.dead_tokens: set[str] = set()
        self.temporarily_down = False
        self.crash = False
        self.calls = 0

    async def send(self, messages):
        from app.core.push import PushResult

        self.calls = self.calls + 1
        if self.crash:
            raise ConnectionError("FCM unreachable")
        results = []
        for message in messages:
            if message.token in self.dead_tokens:
                results.append(PushResult(token=message.token, ok=False, dead_token=True, error="UnregisteredError"))
            elif self.temporarily_down:
                results.append(PushResult(token=message.token, ok=False, retry=True, error="UnavailableError"))
            else:
                self.sent.append(message)
                results.append(PushResult(token=message.token, ok=True))
        return results

    def titles(self) -> list[str]:
        titles = []
        for message in self.sent:
            titles.append(message.title)
        return titles


@pytest.fixture
def push_sender(monkeypatch) -> FakePushSender:
    """The fake FCM, also as the process's sender (get_sender())."""
    import app.core.push as push_module

    sender = FakePushSender()
    monkeypatch.setattr(push_module, "_sender", sender)
    return sender


@pytest.fixture
async def user_client(client):
    """Sara, logged in."""
    await create_user("sara@example.com", name="Sara Ahmed")
    tokens = await login(client, "sara@example.com")
    async with make_client(bearer(tokens)) as logged_in:
        yield logged_in


@pytest.fixture
async def market():
    """The seed's 32 coins and opening prices, quoted at the frozen clock's time."""
    async with TestSessionLocal() as session:
        await seed_market(session)


async def warm_up_pool(connections: int) -> None:
    """
    Open `connections` connections AT THE SAME TIME (pg_sleep makes them
    overlap); the pool keeps them. Race tests need this: on a cold pool each
    request first spends ~30 ms opening a connection, which spreads
    "simultaneous" requests apart so they never actually collide
    (ConnectHub's Phase 1 and 3 lesson).
    """

    async def hold_one():
        async with TestSessionLocal() as session:
            await session.execute(text("SELECT pg_sleep(0.05)"))

    tasks = []
    for _ in range(connections):
        tasks.append(hold_one())
    await asyncio.gather(*tasks)


class QueryCounter:
    """Counts the SQL statements sent to the test database."""

    def __init__(self):
        self.count = 0
        self.statements: list[str] = []

    def reset(self) -> None:
        """Start counting again (both the number AND the list of statements)."""
        self.count = 0
        self.statements = []

    def __call__(self, conn, cursor, statement, parameters, context, executemany):
        self.count = self.count + 1
        self.statements.append(statement)


@pytest.fixture
def query_counter():
    """
    Hooks SQLAlchemy's before_cursor_execute event on the test engine:

        query_counter.reset()
        await client.get(...)
        assert query_counter.count == 1
    """
    from sqlalchemy import event

    counter = QueryCounter()
    event.listen(test_engine.sync_engine, "before_cursor_execute", counter)
    yield counter
    event.remove(test_engine.sync_engine, "before_cursor_execute", counter)


@pytest.fixture
async def db():
    """A session on the test database, for tests that look at rows directly."""
    async with TestSessionLocal() as session:
        yield session


@pytest.fixture
async def make_lock():
    """
    Ingester leader locks on the TEST database (advisory locks are per
    database: these never compete with a dev ingester). All closed at the end.

        first = make_lock()
        await first.acquire()
    """
    from app.ingester.leader import LeaderLock

    locks = []

    def factory(wait_seconds: float = 0.2) -> LeaderLock:
        lock = LeaderLock(settings.test_database_url, wait_seconds=wait_seconds)
        locks.append(lock)
        return lock

    yield factory
    for lock in locks:
        await lock.close()


async def kill_backend_of(lock) -> None:
    """What a crash looks like to PostgreSQL: the lock's backend ends (pg_terminate_backend)."""
    from sqlalchemy import text as sql

    pid = await lock.scalar(sql("SELECT pg_backend_pid()"))
    async with test_engine.begin() as connection:
        await connection.execute(sql("SELECT pg_terminate_backend(:pid)"), {"pid": pid})
