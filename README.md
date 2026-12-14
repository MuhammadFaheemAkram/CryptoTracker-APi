# CryptoTracker API

The backend for **CryptoTracker** (Android + iOS): a live crypto market, watchlist, portfolio and price alerts. Async FastAPI, SQLAlchemy 2 (`AsyncSession` + asyncpg), Alembic, PostgreSQL, Redis, pytest + Hypothesis. (An exchange WebSocket feed and arq arrive in Phase 3.)

- Android app: `~/AndroidStudioProjects/CryptoTracker`
- iOS app: `~/BitFuse/iOS/CryptoTracker`
- Plan: [docs/ROADMAP.md](docs/ROADMAP.md) · The contract with the apps: [docs/API_CONTRACT.md](docs/API_CONTRACT.md) · What each phase built: `docs/PHASE_N_SUMMARY.md` · Ideas, phase by phase: [docs/LEARNING_NOTES.md](docs/LEARNING_NOTES.md)

**Status:**
- Phase 1 committed (`7fc0fa9`): foundation, accounts, exact money, the coin catalogue, the public market API.
- **Phase 2 built, waiting for review:** the ingester (one leader by PostgreSQL advisory lock, a hot standby, fencing tokens), the apps' random walk on the server, the live market in Redis, `GET /v1/market/quotes`.

Port **8016** (8000 Movie, 8001 SpendWise, 8002 Evently, 8004 Momentum, 8006 ConnectHub, 8008 DevJourney, 8010 RoamReady, 8012 TrackLite, 8014 FlagKit).

---

## What This Backend Is For

### 1. The apps had a pretend market
Both apps were built as reactive-streams showcases (Kotlin Flow, Combine) with a **simulated ticker**: prices random-walk on the phone, from a bundled seed file. Everything a real market needs was missing: real prices, history for charts, an account to keep your portfolio, alerts when the app is closed.

### 2. The server owns the market
ONE process on the server (the ingester's leader) owns the market, and every phone gets prices from us, never from an exchange directly. One upstream connection for all users, history kept once, alerts checked once. A second ingester waits as a hot standby: when the leader dies, it continues the market from the exact last price in about 7 ms (measured, [PHASE_2_SUMMARY.md](docs/PHASE_2_SUMMARY.md)). Until Phase 3 connects an exchange, the market is the apps' own random walk, run on the server.

### 3. Exact money
Prices, amounts and totals are `NUMERIC(38, 18)` in PostgreSQL, `Decimal` in Python and **text** on the wire (`"67240.5"`). See [app/domain/money.py](app/domain/money.py).

### 4. Public market, private data
`/v1/market/...` needs no login and may be cached by anyone. `/v1/me...` is yours alone. An account is optional in the apps.

---

## Quick Start

### Setup (once)

```bash
cd ~/BitFuse/Python/cryptotracker-api
```

```bash
python3.15 -m venv .venv
```

```bash
.venv/bin/pip install -r requirements-dev.txt
```

**Databases** (start Postgres.app first: `open -g -a Postgres`):

```bash
psql -h localhost -d postgres -c "CREATE ROLE cryptotracker_api_user LOGIN PASSWORD '<a password>'"
```

```bash
createdb -h localhost -O cryptotracker_api_user cryptotracker_db
```

```bash
createdb -h localhost -O cryptotracker_api_user cryptotracker_test_db
```

**`.env`** (git-ignored, `chmod 600`) holds:
- `DATABASE_URL`, `TEST_DATABASE_URL` (`postgresql+asyncpg://cryptotracker_api_user:…@localhost:5432/cryptotracker_db`);
- `JWT_SECRET_KEY` (32+ characters);
- `DEMO_USER_PASSWORD` (the seeded demo account).

**Redis** (Phase 2) must be running (`brew services start redis`). The dev server uses database 1, the tests database 3.

### Run

```bash
.venv/bin/alembic upgrade head
```

```bash
.venv/bin/python -m scripts.seed_demo_data
```

```bash
.venv/bin/uvicorn app.main:app --port 8016
```

The **ingester** (Phase 2): the process that moves the market. Run it in a second terminal, and, to watch a takeover, the same command again in a third (it waits as the standby):

```bash
.venv/bin/python -m app.ingester
```

Without an ingester the API still works: it serves the last saved prices, and `/ready` says `"market": "stale"`. Ctrl-C (SIGTERM) stops a leader gracefully and the standby continues from its exact last prices. Faster ticks for a demo: `SIM_STEP_MS=200`.

Open http://127.0.0.1:8016/docs. The market needs nothing; for `/v1/me`, use **Authorize** with `demo@cryptotracker.app` as the username and `DEMO_USER_PASSWORD` as the password.

Watch the market's batches arrive:

```bash
redis-cli -n 1 subscribe ct:market:batches
```

### Tests

```bash
.venv/bin/pytest -q
```

```bash
.venv/bin/pyflakes app tests scripts alembic
```

```bash
.venv/bin/alembic check
```

The tests use `TEST_DATABASE_URL` (tables built from the models, emptied after every test), Redis database 3 (emptied around every test) and a frozen clock (2026-12-13 12:00:30 UTC).

Phase 2's measurements: CPU per tick rate (in-process, Redis database 4), and takeovers between two real ingesters (the dev database and Redis database 1: stop your own ingesters first):

```bash
.venv/bin/python -m scripts.measure_ingester cpu
```

```bash
.venv/bin/python -m scripts.measure_ingester failover --rounds 5
```

Changing what the market endpoints send **on purpose** (regenerates `tests/fixtures/contract/*_v1.json`; review the diff):

```bash
UPDATE_CONTRACT=1 .venv/bin/python -m pytest tests/test_contract.py
```

---

## API (Phases 1–2)

| Call | Login | What |
| --- | --- | --- |
| `GET /v1/market/coins` | no | every listed coin by rank, each with its latest `quote` (or `null`); ETag / 304; `public, max-age=5` |
| `GET /v1/market/coins/{id}` | no | one coin, listed or not; 404 `NOT_FOUND` |
| `GET /v1/market/quotes` | no | the live snapshot: `{currency, seq, quotes}`; ETag / 304; `public, max-age=1` (Phase 2) |
| `POST /v1/auth/register` | no | `{name, email, password}` → 201 (`EMAIL_TAKEN`, 10/min per IP) |
| `POST /v1/auth/login` | no | form `username` + `password` → tokens (20/min per IP, 5/min per email) |
| `POST /v1/auth/refresh` | no | `{refresh_token}` → a new pair (rotation, reuse detection) |
| `POST /v1/auth/logout` | no | `{refresh_token}` → 204 |
| `GET /v1/me` · `PATCH /v1/me` | yes | your account; change your name |
| `GET /health` · `GET /ready` | no | liveness / readiness (503 only when PostgreSQL is down); `redis` and `market` (`live` / `stale` / `unknown`) shown |

Full shapes, rules and example bodies: [docs/API_CONTRACT.md](docs/API_CONTRACT.md).

---

## Project Structure

```text
app/
  main.py                      the FastAPI app (the `api` process): one /v1 router, error handlers, middleware
  data/
    coins_seed.json            the starting market: the apps' 32 coins (iOS's file + Android's SHIB week)
  api/
    router.py                  /v1: auth, me, market
    deps.py                    get_current_user (JWT), the services
    openapi_errors.py          every error a route can return, documented in /openapi.json
    routes/
      market.py                GET /v1/market/coins[/{id}], /quotes: ready-made bytes, ETag / 304, public caching
      health.py                /health, /ready (+ Redis and the market's heartbeat)
      auth.py, me.py           ported from FlagKit
  core/
    middleware.py              request id + log line; which paths are private
    http_cache.py              content ETags, If-None-Match, 304
    redis_client.py            the API's Redis client (short timeouts) + make_redis() for the ingester
    config.py                  settings from .env
    database.py, exceptions.py, logging.py, rate_limit.py, security.py, clock.py, db_errors.py   (ported)
  domain/
    money.py                   THE money rules: text <-> Decimal, NUMERIC(38, 18), the 28-digit trap
  market/                      the live market, shared by the ingester (writes) and the API (reads)
    ticks.py                   Tick + the MarketFeed interface
    simulated_feed.py          the apps' random walk, ported from Android
    state.py                   MarketState: the leader's latest quote per coin, conflation
    snapshot.py                Redis: the snapshot, the seq, the term (fencing), the batch channel (Lua)
  ingester/                    the `ingester` process: python -m app.ingester
    leader.py                  who leads: the advisory lock, the blocked standby, the term, the watchdog
    engine.py                  what the leader does: feed -> state -> Redis (250 ms) + PostgreSQL (5 s)
    feeds.py                   which feed to run (MARKET_FEED)
    quote_store.py             the leader's PostgreSQL reads and its never-backwards upsert
    __main__.py                standby -> leader -> standby, signals
  models/
    base.py                    Base, naming convention, Money = NUMERIC(38, 18)
    coin.py                    coins (text ids, never deleted) + quotes_latest (+ seq, received_at) + the term sequence
    user.py, refresh_token.py, rate_limit.py   (ported)
  schemas/
    common.py                  camel_case (not Pydantic's), DecimalText / DecimalTextIn, UtcDateTime
    market.py                  CoinResponse, QuoteResponse, MarketCoinsResponse, MarketQuotesResponse
    auth.py, errors.py, health.py
  services/
    market_view.py             the API's market: catalogue every 10 s, prices from Redis, built once per batch
    market_service.py          the per-request door to it
    market_seed.py             load + check the seed, insert what's missing
    auth_service.py, me_service.py   (ported)
  repositories/                users and refresh tokens (ported)
alembic/                       migrations (async env)
scripts/
  seed_demo_data.py            the 32 coins + demo@cryptotracker.app
  measure_ingester.py          Phase 2: CPU per tick rate, takeover silence
tests/
  conftest.py                  test database + Redis 3, frozen clock, clients, `market`, `make_lock`
  fixtures/contract/           the example bodies the apps will decode (7A)
  test_money.py                the money format, incl. Hypothesis over every storable amount
  test_simulated_feed.py, test_market_state.py, test_snapshot.py, test_leader.py, test_engine.py, test_market_live.py
  test_market_seed.py, test_market_api.py, test_contract.py
  test_auth.py, test_errors_and_health.py   (ported)
docs/
  ROADMAP.md, API_CONTRACT.md, PHASE_N_SUMMARY.md, LEARNING_NOTES.md
```

---

## The Three Processes (from Phase 2)

```text
        ingester A (LEADER, term 53)                 ingester B (STANDBY)
        feed -> MarketState                          blocked in pg_advisory_lock(K)
          |  every 250 ms: what moved                (woken by PostgreSQL when A's
          v                                           connection ends)
   Redis  ct:market:quotes (hash) + seq + term + heartbeat
          PUBLISH ct:market:batches {"seq": 1762, "quotes": [...]}
          |  every 5 s
          v
   PostgreSQL quotes_latest (the durable copy)

        api ×N:  catalogue (PostgreSQL, every 10 s) + prices (Redis, per request)
```

---

## One Request, Start to Finish: `GET /v1/market/coins`

```text
Phone:  GET /v1/market/coins
        If-None-Match: "mk-5433c0a87be0e6e7"

1. middleware.py           picks a request id, starts the timer
2. deps.get_market_service no user: the market is public
3. market_view.coins_document
     a. catalogue older than 10 s?        -> ONE SELECT: coins LEFT JOIN quotes_latest
                                             ORDER BY rank NULLS LAST, id
     b. Redis GET ct:market:seq           -> 1762
        a new seq?                        -> the Lua read: seq + the whole hash, atomically
        Redis down?                       -> no live prices; don't ask again for 2 s
     c. built for (catalogue 4, seq 1762)? -> the ready bytes + ETag      (almost always)
        else: each listed coin + its quote (Redis's, else quotes_latest's) -> bytes, ETag
4. routes/market.py        If-None-Match matches?  -> 304, no body
                           else                    -> 200 + the ready bytes
                           both with Cache-Control: public, max-age=5
5. middleware.py           adds X-Request-ID, logs "GET /v1/market/coins 304 0.4ms"
                           (the path only: never the query string, never a header)
```

Measured (dev server, a client on the same Mac, warm):
- **Phase 2:** 200 in p50 0.46 ms / p99 1.70 ms (17,780 bytes); 304 in p50 0.45 ms. A request touches neither PostgreSQL nor the JSON encoder; it does one Redis `GET`.
- **Phase 1:** 200 in 2.39 ms, 304 in 2.23 ms (one SELECT and the whole JSON every time).

---

## Design Decisions

- **Everything under `/v1`.** No dashboard, so no second API: the apps are the only clients. Privacy is decided by path: `/v1/me…` and `/v1/auth…` are `private, no-store`; the market says `public, max-age=5`. (The roadmap's sketch had `/auth` and `/me` without the prefix.)
- **Money is `NUMERIC(38, 18)` / `Decimal` / text**, with one parser and one formatter. Percentages and chart points are JSON numbers.
- **Coin ids are CoinGecko's text ids**, the ones the apps already store. Never the symbol, never deleted (`is_listed = false` instead).
- **The quote is nested** (`coin.quote`), not flat like the apps' seed: from Phase 2 the price comes from a different place than the catalogue, and a coin may have no price yet (`null`).
- **The seed is iOS's file + Android's SHIB sparkline.** The two apps' seeds agree on every number except SHIB's week, which iOS still has as one repeated value (the bug Android fixed). A flat week is now refused by the seed check.
- **Seeding never overwrites** (`ON CONFLICT DO NOTHING`): later phases own the rows.
- **gzip once per batch, negotiated** (Phase 2, FlagKit's way): each prepared document is compressed when it's built, never per request. A phone gets `"mk-…-gzip"` when it sends `Accept-Encoding: gzip`, and either ETag gets a 304. Not Starlette's GZip middleware, which would give two different byte sequences the same strong ETag.
- **Our own camelCase rule:** Pydantic's `to_camel` turns `change_24h_pct` into `change24HPct`.

**Phase 2: the ingester**
- **One writer, one standby.** A PostgreSQL session-level advisory lock picks the leader. The standby blocks inside `pg_advisory_lock` and is woken the moment the lock frees, so there's no polling interval. `lock_timeout` slices (5 s) only prove its own connection still works.
- **Fencing in the storage.** Each leader takes a term from `ingester_term_seq`. Redis's write script refuses a lower term. PostgreSQL writes use the lock's own connection, so they fail once the lock is gone.
- **The apps' walk, Android's version.** The server ports Android's `PriceTicker` (sparkline volatility, pull to the anchor, a 1e-8 floor), not iOS's (|24 h change| / 3, a 0.0001 floor that makes SHIB jump +315 % on its first tick).
- **Batches every 250 ms, saves every 5 s.** Each moved coin is sent once per batch with its latest price (conflation). One Lua script writes the hash, the seq, the heartbeat and the published batch atomically.
- **A seq that only goes up:** Redis INCRs it, and the leader's floor survives a `FLUSHDB`.
- **Redis is a copy.** With Redis down, the leader keeps the market in memory and PostgreSQL, and the API serves PostgreSQL's prices. `/ready` reports Redis and the market but only fails for PostgreSQL.
- **A graceful stop never cancels a statement:** the loops finish their current write, then the leader sends its last batch and save, and unlocks.

---

## Exercises

1. Call `GET /v1/market/coins/shiba-inu` and find SHIB's price. Then look at the row in psql (`SELECT price FROM quotes_latest WHERE coin_id = 'shiba-inu'`). Why do the two look different, and are they the same number?
2. In a Python shell: `from decimal import Decimal; d = Decimal("12345678901234567890.123456789012345678"); format(d.normalize(), "f")`. Now try `app.domain.money.decimal_to_text(d)`. Explain the difference.
3. Add ten times `0.1` as floats and as `Decimal("0.1")`. What would each do to a portfolio of ten 0.1 BTC purchases?
4. Call the list, then call it again with `If-None-Match` set to the ETag you got. Now change bitcoin's price in psql and call it again with the same header. What changed, and why?
5. In `app/schemas/common.py`, switch `alias_generator` to Pydantic's `to_camel` and run the tests. Which ones fail, and what would the Android app have seen?
6. Set one coin's `is_listed` to false. Is it in the list? Can you still `GET` it by id? Why does Phase 6's portfolio need that?
7. Delete solana's row from `quotes_latest`. What does the list show for it, and what would a plain `JOIN` have done?
8. Run `python -m scripts.seed_demo_data` after changing a price in psql. Did the seed put the old price back? Which line decides that?
9. Call `GET /v1/me` without a token and look at `Cache-Control`. Why does an ERROR on that path need it too?
10. Change bitcoin's `name` in the seed file and run `tests/test_contract.py`. Read the failure, then regenerate the fixture with `UPDATE_CONTRACT=1` and look at `git diff`.

**Phase 2**

11. Start two ingesters. Which one logs "Leading as term …"? Run `SELECT pid, application_name, wait_event_type FROM pg_stat_activity WHERE application_name = 'cryptotracker-ingester'`. What is the standby doing, according to PostgreSQL?
12. `kill -9` the leader while `redis-cli -n 1 subscribe ct:market:batches` is open. Compare the seq of the last batch before and the first batch after. Is Bitcoin's price continuous?
13. With one ingester running, run `redis-cli -n 1 set ct:market:term 999999`. What does the ingester log, and what does it do next? Why is that the right behaviour for a leader that was replaced while frozen?
14. Run `redis-cli -n 1 flushdb` while the market runs. Call `/v1/market/quotes` a few times. What happens to `seq`, and how many coins does the next batch carry?
15. Stop Redis (`brew services stop redis`) for 20 seconds, call the market, then start it again. What did a phone see, and what did the ingester log?
16. Stop every ingester and watch `/ready` for 10 seconds. Why does `market` change but `status` stay `ready`?
17. Call `/v1/market/coins` with `Accept-Encoding: gzip` and then without. Compare the sizes and ETags. Send the plain ETag as `If-None-Match` with gzip: why is it a 304?
18. In `app/market/simulated_feed.py`, set `REVERSION = 0` and run `tests/test_simulated_feed.py`. Then start an ingester with `SIM_STEP_MS=20` and watch Tether. What did Android see on screen before this constant existed?
19. In `MarketEngine.run`, cancel all four tasks on stop (the old code) and run `tests/test_engine.py -k graceful_stop_during`. Read the error: why can't SQLAlchemy use the connection any more?
20. Run `python -m scripts.measure_ingester failover`. Why is a graceful handover (SIGTERM) slower than a crash (`kill -9`)?
