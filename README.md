# CryptoTracker API

The backend for **CryptoTracker** (Android + iOS): a live crypto market, watchlist, portfolio and price alerts. Async FastAPI, SQLAlchemy 2 (`AsyncSession` + asyncpg), Alembic, PostgreSQL, pytest + Hypothesis. (Redis, an exchange WebSocket feed and arq arrive in Phases 2–3.)

- Android app: `~/AndroidStudioProjects/CryptoTracker`
- iOS app: `~/BitFuse/iOS/CryptoTracker`
- Plan: [docs/ROADMAP.md](docs/ROADMAP.md) · The contract with the apps: [docs/API_CONTRACT.md](docs/API_CONTRACT.md) · What each phase built: `docs/PHASE_N_SUMMARY.md` · Ideas, phase by phase: [docs/LEARNING_NOTES.md](docs/LEARNING_NOTES.md)

**Status:** Phase 1 built (foundation, accounts, exact money, the coin catalogue, the public market API), waiting for review. Not committed yet.

Port **8016** (8000 Movie, 8001 SpendWise, 8002 Evently, 8004 Momentum, 8006 ConnectHub, 8008 DevJourney, 8010 RoamReady, 8012 TrackLite, 8014 FlagKit).

---

## What This Backend Is For

### 1. The apps had a pretend market
Both apps were built as reactive-streams showcases (Kotlin Flow, Combine) with a **simulated ticker**: prices random-walk on the phone, from a bundled seed file. Everything a real market needs was missing: real prices, history for charts, an account to keep your portfolio, alerts when the app is closed.

### 2. The server owns the market
From Phase 2, ONE process on the server (the ingester) reads the market and every phone gets prices from us, never from an exchange directly. One upstream connection for all users, history kept once, alerts checked once.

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

Open http://127.0.0.1:8016/docs. The market needs nothing; for `/v1/me`, use **Authorize** with `demo@cryptotracker.app` as the username and `DEMO_USER_PASSWORD` as the password.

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

The tests use `TEST_DATABASE_URL` (tables built from the models, emptied after every test) and a frozen clock (2026-12-13 12:00:30 UTC).

Changing what the market endpoints send **on purpose** (regenerates `tests/fixtures/contract/*_v1.json`; review the diff):

```bash
UPDATE_CONTRACT=1 .venv/bin/python -m pytest tests/test_contract.py
```

---

## API (Phase 1)

| Call | Login | What |
| --- | --- | --- |
| `GET /v1/market/coins` | no | every listed coin by rank, each with its latest `quote` (or `null`); ETag / 304; `public, max-age=5` |
| `GET /v1/market/coins/{id}` | no | one coin, listed or not; 404 `NOT_FOUND` |
| `POST /v1/auth/register` | no | `{name, email, password}` → 201 (`EMAIL_TAKEN`, 10/min per IP) |
| `POST /v1/auth/login` | no | form `username` + `password` → tokens (20/min per IP, 5/min per email) |
| `POST /v1/auth/refresh` | no | `{refresh_token}` → a new pair (rotation, reuse detection) |
| `POST /v1/auth/logout` | no | `{refresh_token}` → 204 |
| `GET /v1/me` · `PATCH /v1/me` | yes | your account; change your name |
| `GET /health` · `GET /ready` | no | liveness / readiness (503 when PostgreSQL is down) |

Full shapes, rules and example bodies: [docs/API_CONTRACT.md](docs/API_CONTRACT.md).

---

## Project Structure

```text
app/
  main.py                      the FastAPI app: one /v1 router, error handlers, middleware
  data/
    coins_seed.json            the starting market: the apps' 32 coins (iOS's file + Android's SHIB week)
  api/
    router.py                  /v1: auth, me, market
    deps.py                    get_current_user (JWT), the services
    openapi_errors.py          every error a route can return, documented in /openapi.json
    routes/
      market.py                GET /v1/market/coins[/{id}]: ETag / 304, public caching
      auth.py, me.py, health.py      ported from FlagKit
  core/
    middleware.py              request id + log line; which paths are private
    http_cache.py              content ETags, If-None-Match, 304
    config.py                  settings from .env
    database.py, exceptions.py, logging.py, rate_limit.py, security.py, clock.py, db_errors.py   (ported)
  domain/
    money.py                   THE money rules: text <-> Decimal, NUMERIC(38, 18), the 28-digit trap
  models/
    base.py                    Base, naming convention, Money = NUMERIC(38, 18)
    coin.py                    coins (text ids, never deleted) + quotes_latest (one price per coin)
    user.py, refresh_token.py, rate_limit.py   (ported)
  schemas/
    common.py                  camel_case (not Pydantic's), DecimalText / DecimalTextIn, UtcDateTime
    market.py                  CoinResponse, QuoteResponse, MarketCoinsResponse
    auth.py, errors.py, health.py
  services/
    market_seed.py             load + check the seed, insert what's missing
    market_service.py          the one-statement market query
    auth_service.py, me_service.py   (ported)
  repositories/                users and refresh tokens (ported)
alembic/                       migrations (async env)
scripts/
  seed_demo_data.py            the 32 coins + demo@cryptotracker.app
tests/
  conftest.py                  test database, frozen clock, clients, the `market` fixture
  fixtures/contract/           the example bodies the apps will decode (7A)
  test_money.py                the money format, incl. Hypothesis over every storable amount
  test_market_seed.py, test_market_api.py, test_contract.py
  test_auth.py, test_errors_and_health.py   (ported)
docs/
  ROADMAP.md, API_CONTRACT.md, PHASE_1_SUMMARY.md, LEARNING_NOTES.md
```

---

## One Request, Start to Finish: `GET /v1/market/coins`

```text
Phone:  GET /v1/market/coins
        If-None-Match: "mk-6461827ab65d0128"

1. middleware.py           picks a request id, starts the timer
2. deps.get_market_service no user: the market is public
3. market_service.list_coins
     ONE SELECT: coins LEFT OUTER JOIN quotes_latest
                 WHERE is_listed ORDER BY rank NULLS LAST, id
     each row -> CoinResponse (Decimal -> "67240.5" by DecimalText)
4. routes/market.py        model_dump(by_alias=True) -> camelCase dict
     canonical JSON -> SHA-256 -> ETag "mk-…"
     If-None-Match matches?  -> 304, no body
     else                    -> 200 + the JSON
     both with Cache-Control: public, max-age=5
5. middleware.py           adds X-Request-ID, logs "GET /v1/market/coins 304 2.2ms"
                           (the path only: never the query string, never a header)
```

Measured in Phase 1 (dev server, a client on the same Mac, warm): 200 in p50 2.39 ms / p99 2.89 ms (17,518 bytes); 304 in p50 2.23 ms / p99 3.37 ms (0 bytes). The 304 saves the download, not the server's work: Phase 2 builds the list once per change.

---

## Design Decisions

- **Everything under `/v1`.** No dashboard, so no second API: the apps are the only clients. Privacy is decided by path: `/v1/me…` and `/v1/auth…` are `private, no-store`; the market says `public, max-age=5`. (The roadmap's sketch had `/auth` and `/me` without the prefix.)
- **Money is `NUMERIC(38, 18)` / `Decimal` / text**, with one parser and one formatter. Percentages and chart points are JSON numbers.
- **Coin ids are CoinGecko's text ids**, the ones the apps already store. Never the symbol, never deleted (`is_listed = false` instead).
- **The quote is nested** (`coin.quote`), not flat like the apps' seed: from Phase 2 the price comes from a different place than the catalogue, and a coin may have no price yet (`null`).
- **The seed is iOS's file + Android's SHIB sparkline.** The two apps' seeds agree on every number except SHIB's week, which iOS still has as one repeated value (the bug Android fixed). A flat week is now refused by the seed check.
- **Seeding never overwrites** (`ON CONFLICT DO NOTHING`): later phases own the rows.
- **No gzip yet:** done once per snapshot in Phase 2 (FlagKit's way), not by a middleware that would give two byte sequences the same strong ETag.
- **Our own camelCase rule:** Pydantic's `to_camel` turns `change_24h_pct` into `change24HPct`.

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
