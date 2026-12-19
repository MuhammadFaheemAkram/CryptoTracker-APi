# CryptoTracker API

The backend for **CryptoTracker** (Android + iOS): a live crypto market, watchlist, portfolio and price alerts. Async FastAPI, SQLAlchemy 2 (`AsyncSession` + asyncpg), Alembic, PostgreSQL, Redis, arq, websockets, httpx, pytest + Hypothesis. Real prices from Coinbase's public WebSocket feed and CoinGecko, streamed to the phones over our own WebSocket.

- Android app: `~/AndroidStudioProjects/CryptoTracker`
- iOS app: `~/BitFuse/iOS/CryptoTracker`
- Plan: [docs/ROADMAP.md](docs/ROADMAP.md) · The contract with the apps: [docs/API_CONTRACT.md](docs/API_CONTRACT.md) and [docs/STREAM_PROTOCOL.md](docs/STREAM_PROTOCOL.md) · What each phase built: `docs/PHASE_N_SUMMARY.md` · Ideas, phase by phase: [docs/LEARNING_NOTES.md](docs/LEARNING_NOTES.md)

**Status:**
- Phase 1 committed (`7fc0fa9`): foundation, accounts, exact money, the coin catalogue, the public market API.
- Phase 2 committed (`ea12ff3`): the ingester (one leader by PostgreSQL advisory lock, a hot standby, fencing tokens), the apps' random walk on the server, the live market in Redis, `GET /v1/market/quotes`.
- Phase 3 committed (`088199b`): real prices (Coinbase's WebSocket, CoinGecko polled as the fallback), the worker (catalogue every 5 min, sources every 30 min), the bad-tick filter, `stale` on every quote.
- Phase 4 committed (`38867b8`): the live stream to the apps, `GET /v1/ws` (subscribe to the coins on screen at 1 s / 2 s / 5 s), one hub per API process, conflation and slow-consumer eviction, a drain that spreads reconnects; measured with 2,000 and 5,000 phones.
- Phase 5 committed (`ba2d520`): candles and charts: minute candles from the ingester (daily partitions, 14 days), replaced by Coinbase's own every 5 minutes; hours and days rolled up by the worker; first-run history; `GET /v1/market/coins/{id}/chart?range=LIVE|1D|7D|1M|1Y|ALL`, cached until its next bucket closes; the 24 h change and the sparklines from our own candles.
- Phase 6A committed (`2db6af1`): your data, part 1: a watchlist in your own order (fractional keys, idempotent star / unstar, a one-time import of the phone's stars), settings that follow you to a new phone (currency, appearance), and real currency conversion from the ECB's daily rates (`GET /v1/fx`).
- Phase 6B committed (`1640ab2`): the portfolio as a ledger: BUY / SELL / TRANSFER_IN with ids made on the phone (a retry never buys twice), FIFO cost basis and realized / unrealized profit, `409 INSUFFICIENT_BALANCE` at any moment with a race test, every transaction at its day's exchange rate (provisional rates made final by the worker), the value history, and the one-time import of the phone's holdings.
- Phase 7A committed (`cc9c2f6`): price alerts. Above / below a price in your own currency, or a 24 h move; one-time or repeating with a margin; checked in the leading ingester against every fresh price (3.5 µs against 100,000 alerts), fired exactly once by one conditional statement that also writes the notification; never from stale or seed prices.
- Phase 7B committed (`479ff06`): the alert reaches the phone. Devices (installation + FCM token; login takes a shared phone over, logout stops its pushes); the notification row is the push outbox, written by the same firing statement; the ingester announces each flush on Redis (to the stream) and queues a push job (to the worker); the worker pushes through FCM (one summary for several, dead tokens forgotten, retries with backoff, a sweeper for anything lost); the stream's `auth` / `alert` messages for the open app. Live: the exchange's time → on the stream p50 287 ms, → pushed p50 355 ms; real FCM answers in p50 213 ms (the worker warms it up at start). Findings and numbers: [docs/PHASE_7B_SUMMARY.md](docs/PHASE_7B_SUMMARY.md).
- Phase 8A committed (`554e38a`): running it like production. One image and Docker Compose (2 API replicas, 2 ingesters, the worker, nginx, PostgreSQL, Redis, Jaeger, Prometheus); metrics read at scrape time plus histograms (feed lag, a batch's age at each API, sends, FCM) and 14 alert rules; tracing from a request to its SQL, and one trace from an alert firing in the ingester through the worker to FCM. Chaos under 4,000 phones: kill -9 the leader, Redis, an API replica; cut the exchange; rolling restarts. 4,000 of 4,000 ended up to date with 0 failed connects, after two real fixes (nginx shut both replicas out after a rolling restart; cutting the internet cut the database). Findings and numbers: [docs/PHASE_8A_SUMMARY.md](docs/PHASE_8A_SUMMARY.md).
- Phase 8B committed (`67670f8`): fuzzing and the final load test. Schemathesis on every REST operation (single and stateful passes, a reviewed baseline of 11 business rules) found three real bugs: numbers accepted as dates (`"executedAt": 1765000000` would have stored a 2025 purchase), a 500 on a date without a zone, a 500 on a 5×10²⁷ percentage. A model-based fuzz of the stream (2,000 random conversations, concurrent churn) found none. The load test (open loop, 4,000 phones held) found full garbage collections stopping each replica for ~200 ms: freezing the startup heap and a larger young generation took the p99 at 200/s from 1,460 ms to 59 ms. Capacity: ~400 requests/s on two replicas, one core each. Findings and numbers: [docs/PHASE_8B_SUMMARY.md](docs/PHASE_8B_SUMMARY.md).
- Android 7A committed (`98ee765` in the app repo, `feature/api-binding`): the app on this API. The market, charts and FX from `/v1/market` and `/v1/fx`; "Sign in to sync"; the watchlist, the ledger (Buy / Sell / Transfer in) and settings synced with Room as the offline source of truth; FIFO checked against 312 ledgers exported from this repo's own code (`scripts/export_ledger_vectors.py`). Quotes are polled in 7A; the stream comes in 7B.
- Android 7B committed (`9133711` in the app repo, `feature/api-binding`): quotes over `/v1/ws` (subscribe with the Settings interval as `throttleMs`, Paused unsubscribes, the background disconnects, `closing.retryMs` and jittered backoff, the poll as fallback), a Live / Reconnecting / Delayed chip, price alerts and notifications on `/v1/me/alerts` and `/v1/me/notifications`, FCM push registered with `PUT /v1/me/devices` (tap opens Coin Detail). Checked live against this Compose stack, including real FCM pushes to the emulator (background, tap → Coin Detail warm and after process death, foreground deduped against the stream, a dead token cleared after `NotRegistered`).
- iOS 7A committed (`b6097e1` in the app repo, `feature/api-binding`): the app on this API with `URLSession`, the Keychain and SwiftData as the offline source of truth; the market, charts and FX; "Sign in to sync" for the watchlist (drags as `move {afterCoinId}`), the ledger and settings; FIFO checked against the same 312 exported ledgers (3 differ by 1e-18: Swift's `Decimal` keeps 38 digits). Quotes are polled; the stream comes in 7B.
- iOS 7B committed (`500bc37` in the app repo, `feature/api-binding`): quotes over `/v1/ws` with `URLSessionWebSocketTask` behind the same `CurrentValueSubject` (Paused unsubscribes, the background disconnects, `closing.retryMs` and jittered backoff, heartbeat silence, the poll as fallback), a Live / Reconnecting / Delayed chip, price alerts and notifications with a bell and an in-app banner, the device registered with `PUT /v1/me/devices` with `pushToken: null` (no APNs without a paid Apple account; pushes checked with `simctl push`: tap → Coin Detail warm and cold, foreground deduped against the stream). 422 tests; 14 of 14 mutants caught.

Port **8016** (8000 Movie, 8001 SpendWise, 8002 Evently, 8004 Momentum, 8006 ConnectHub, 8008 DevJourney, 8010 RoamReady, 8012 TrackLite, 8014 FlagKit).

---

## What This Backend Is For

### 1. The apps had a pretend market
Both apps were built as reactive-streams showcases (Kotlin Flow, Combine) with a **simulated ticker**: prices random-walk on the phone, from a bundled seed file. Everything a real market needs was missing: real prices, history for charts, an account to keep your portfolio, alerts when the app is closed.

### 2. The server owns the market
ONE process on the server (the ingester's leader) owns the market, and every phone gets prices from us, never from an exchange directly. One upstream connection for all users, history kept once, alerts checked once. A second ingester waits as a hot standby: when the leader dies, it continues the market from the exact last price in about 7 ms (measured, [PHASE_2_SUMMARY.md](docs/PHASE_2_SUMMARY.md)). The prices are real (Phase 3): Coinbase's trades for the 27 coins it lists, CoinGecko's prices for the rest and as everyone's fallback. The apps' random walk is still there as the demo market (`MARKET_FEED=simulated`).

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
- `DEMO_USER_PASSWORD` (the seeded demo account);
- `MARKET_FEED=live` for real prices (Phase 3; the default is `simulated`, the apps' random walk, which needs no internet);
- optionally `CANDLE_BACKFILL=true|false` (Phase 5): whether the worker loads history from the exchanges. The default follows `MARKET_FEED`: on with `live`, off with `simulated` (a random walk has no history to agree with);
- optionally `PUSH_PROVIDER=fcm` and `FIREBASE_CREDENTIALS_FILE=secrets/firebase-service-account.json` (Phase 7B): real push notifications through Firebase Cloud Messaging (project `cryptotracker-2dec6`). The default `log` writes each push to the worker's log instead. The service-account key goes in `secrets/` (git-ignored, `chmod 600`), never in git. The tests always use `log`, whatever `.env` says;
- optionally `COINGECKO_API_KEY`: CoinGecko's free Demo key, which you create yourself at coingecko.com/en/developers/dashboard. Without it the same API answers by IP with a lower limit, which our ~1.2 calls a minute stay well under.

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

Without an ingester the API still works: it serves the last saved prices, and `/ready` says `"market": "stale"`. Ctrl-C (SIGTERM) stops a leader gracefully and the standby continues from its exact last prices. Faster ticks for the simulated market: `SIM_STEP_MS=200`.

The **worker** (Phase 3): the catalogue from CoinGecko every 5 minutes, and which coins Coinbase trades (`coin_sources`) every 30 minutes. Both also run at start, so run it once before the first live ingester, or every coin is polled from CoinGecko until it does. From Phase 5 it also keeps the candles: minute partitions, Coinbase's own minutes every 5 minutes, roll-ups every minute, sparklines hourly, and on the first run with `MARKET_FEED=live` the history (a month of hours, every day since each coin was listed: a few minutes of calls):

```bash
.venv/bin/python -m app.worker
```

Open http://127.0.0.1:8016/docs. The market needs nothing; for `/v1/me`, use **Authorize** with `demo@cryptotracker.app` as the username and `DEMO_USER_PASSWORD` as the password.

The worker also loads the ECB's exchange rates (Phase 6A): the first run fetches everything since 2010 in one call, then it checks hourly. The rates in force today:

```bash
curl -s "http://127.0.0.1:8016/v1/fx"
```

Your portfolio (Phase 6B; `$TOKEN` from `/v1/auth/login`): record a purchase with an id made on your side, then see the position in euros:

```bash
curl -s -X POST http://127.0.0.1:8016/v1/me/portfolio/transactions -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" -d "{\"id\": \"$(uuidgen)\", \"coinId\": \"bitcoin\", \"type\": \"BUY\", \"amount\": \"0.1\", \"price\": \"40000\", \"currency\": \"USD\", \"executedAt\": \"2026-11-01T10:00:00Z\"}"
```

```bash
curl -s "http://127.0.0.1:8016/v1/me/portfolio?currency=EUR" -H "Authorization: Bearer $TOKEN"
```

A price alert (Phase 7A): "tell me when Bitcoin goes above €65,000", then what your alerts said:

```bash
curl -s -X POST http://127.0.0.1:8016/v1/me/alerts -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" -d "{\"id\": \"$(uuidgen)\", \"coinId\": \"bitcoin\", \"kind\": \"PRICE_ABOVE\", \"price\": \"65000\", \"currency\": \"EUR\"}"
```

```bash
curl -s http://127.0.0.1:8016/v1/me/notifications -H "Authorization: Bearer $TOKEN"
```

Pushes (Phase 7B): register a device (the apps do this after login), and the next alert that fires is pushed by the **worker**: with `PUSH_PROVIDER=log` you see it in the worker's log as `PUSH (log only) to ...`. Log in with `-H "X-Installation-ID: <the same uuid>"` so that logging out stops the pushes:

```bash
curl -s -X PUT http://127.0.0.1:8016/v1/me/devices/$(uuidgen) -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" -d '{"platform": "ANDROID", "pushToken": "a-made-up-token-for-the-log-sender"}'
```

Does a Firebase key work (a dry run: FCM checks the key and sends nothing), and a real push to a phone (the token from the app's debug log):

```bash
PUSH_PROVIDER=fcm .venv/bin/python -m scripts.check_fcm
```

```bash
PUSH_PROVIDER=fcm .venv/bin/python -m scripts.check_fcm --token <fcm-token>
```

A chart (Phase 5): the last hour of minutes, then a year of days:

```bash
curl -s "http://127.0.0.1:8016/v1/market/coins/bitcoin/chart?range=LIVE"
```

```bash
curl -s "http://127.0.0.1:8016/v1/market/coins/bitcoin/chart?range=1Y"
```

Watch the market's batches arrive:

```bash
redis-cli -n 1 subscribe ct:market:batches
```

Be a phone on the stream (Phase 4; the protocol is [docs/STREAM_PROTOCOL.md](docs/STREAM_PROTOCOL.md)): connect, then type a subscribe line and watch the quotes come once a second:

```bash
.venv/bin/python -m websockets ws://127.0.0.1:8016/v1/ws
```

```text
{"type": "subscribe", "coins": ["bitcoin", "solana"], "throttleMs": 1000}
```

Logged in, also receive your alerts on it (Phase 7B): send your access token, and an alert that fires arrives at once as `{"type": "alert", "notification": {…}}`:

```text
{"type": "auth", "token": "<access token>"}
```

### Run it like production: Docker Compose (Phase 8)

Everything in containers, the way it would run on a server (Colima or Docker Desktop; `colima start` after the Mac slept). `.env` needs `POSTGRES_PASSWORD` too, and the Firebase key in `secrets/firebase-service-account.json` (or `COMPOSE_PUSH_PROVIDER=log`). Build the one image:

```bash
docker compose build migrate
```

The coins and the demo account first (this starts PostgreSQL and runs the migrations), so that the worker's first run already finds the coins:

```bash
docker compose --profile demo run --rm seed
```

Then everything:

```bash
docker compose up -d
```

| What | Where |
| --- | --- |
| the API and the stream, through nginx | http://localhost:8096 (`ws://localhost:8096/v1/ws`) |
| traces | http://localhost:16696 (Jaeger) |
| metrics and alert rules | http://localhost:9096 (Prometheus: `/targets`, `/alerts`) |
| PostgreSQL from this Mac | `localhost:5456` |

`curl` through the Mac's system proxy loses headers: add `--noproxy '*'`. Which ingester leads, and what each one says:

```bash
docker compose logs ingester | grep -E "Leading|Standby|Stepped"
```

Thousands of phones on the stream, from INSIDE the Compose network (Colima's port forwarder gives up past ~4,000 connections from the Mac), and the chaos of Phase 8A: break things from another terminal while it runs (the summary's table lists what was done):

```bash
COMPOSE_STREAM_MAX_PER_IP=10000 docker compose up -d api
```

```bash
docker run --rm --network cryptotracker-api_internal --ulimit nofile=65536:65536 -v "$PWD/scripts:/app/scripts:ro" cryptotracker-api:local python -m scripts.chaos_streams --sockets 4000 --seconds 600
```

Phase 8B's load test: the apps' screens at scheduled rates (open loop), from inside the network, while the phones above are held. It makes 400 people with tokens, steps through the rates, and deletes them at the end; it stops at 1% errors or a p99 over 1 s:

```bash
docker compose run --rm --no-deps -v "$PWD/scripts:/app/scripts:ro" -e LOG_LEVEL=WARNING api python -m scripts.load_final --people 400 --rates 200,400 --step-seconds 45
```

The garbage collector's settings for a comparison (the defaults are `true` and `20000`):

```bash
COMPOSE_STREAM_MAX_PER_IP=10000 COMPOSE_GC_FREEZE=false COMPOSE_GC_YOUNG_THRESHOLD=2000 docker compose up -d api
```

```bash
docker compose down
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

The tests use `TEST_DATABASE_URL` (tables built from the models, emptied after every test), Redis database 3 (emptied around every test) and a frozen clock (2026-12-13 12:00:30 UTC). They never touch the internet: Coinbase is a fake WebSocket server on 127.0.0.1 plus a recording of its real feed, and CoinGecko answers with recorded responses. The one test that calls the real services runs only when asked:

```bash
LIVE_TESTS=1 .venv/bin/pytest tests/test_live_upstreams.py
```

Phase 2's measurements: CPU per tick rate (in-process, Redis database 4), and takeovers between two real ingesters (the dev database and Redis database 1: stop your own ingesters first):

```bash
.venv/bin/python -m scripts.measure_ingester cpu
```

```bash
.venv/bin/python -m scripts.measure_ingester failover --rounds 5
```

Phase 8B's REST fuzz (its own API on port 8017, the test database, Redis 5; reports in `var/fuzz/`). It fails on anything not in `scripts/fuzz_baseline.json`:

```bash
.venv/bin/python -m scripts.fuzz_api --examples 100
```

```bash
.venv/bin/python -m scripts.fuzz_api --examples 100 --with-nul
```

The stream fuzz is in the normal suite (60 examples); harder:

```bash
STREAM_FUZZ_EXAMPLES=2000 .venv/bin/pytest tests/test_stream_fuzz.py
```

Changing what the market endpoints send **on purpose** (regenerates `tests/fixtures/contract/*_v1.json`; review the diff):

```bash
UPDATE_CONTRACT=1 .venv/bin/python -m pytest tests/test_contract.py
```

---

## Deployment (AWS EC2)

Runs on the same EC2 instance as SpendWise and the other APIs: one Nginx site with HTTPS, one path per API. This API lives at **`https://<domain>/cryptotracker/`** (the stream at `wss://<domain>/cryptotracker/v1/ws`), as three systemd services: `cryptotracker-api` on `127.0.0.1:8016`, `cryptotracker-ingester` (the live market) and `cryptotracker-worker`, with the server's own Redis and a Neon database. Live prices need no key (Coinbase's public feed, CoinGecko, the ECB's rates); a free CoinGecko Demo key is recommended and a Firebase key is optional (pushes). One-time setup is `deploy/ec2/setup_server.sh`; after that every deploy (migrations included) is one command from your Mac:

```bash
ssh spendwise-ec2 'sudo bash /opt/cryptotracker/cryptotracker-api/deploy/ec2/deploy.sh'
```

Steps, the keys and outside services, the Neon URL change for asyncpg, the WebSocket behind Nginx and push notifications: **[docs/DEPLOY_EC2.md](docs/DEPLOY_EC2.md)**.

---

## API (Phases 1–7B)

| Call | Login | What |
| --- | --- | --- |
| `GET /v1/market/coins` | no | every listed coin by rank, each with its latest `quote` (or `null`); ETag / 304; `public, max-age=5` |
| `GET /v1/market/coins/{id}` | no | one coin, listed or not; 404 `NOT_FOUND` |
| `GET /v1/market/quotes` | no | the live snapshot: `{currency, seq, quotes}`; ETag / 304; `public, max-age=1` (Phase 2). Every quote has `source` and `stale` (Phase 3) |
| `GET /v1/market/coins/{id}/chart?range=` | no | history (Phase 5): `LIVE` (last hour, 1 min), `1D` (5 min), `7D` (1 h), `1M` (4 h), `1Y` (1 day), `ALL`; closed buckets only, ≤ 366 points, `nextUpdateAt`; ETag / 304, `max-age` ≤ 60 |
| `GET /v1/fx[?date=YYYY-MM-DD]` | no | the ECB's rates in force that day (Phase 6A): `{"USD": "1", "EUR": "0.93171", …}`, `stale`; ETag / 304, `max-age` 1 h |
| `GET /v1/ws` (WebSocket) | no | the live stream (Phase 4): `subscribe {coins, throttleMs}` → `snapshot`, then `quotes` at the phone's pace; `auth {token}` → your `alert`s too (Phase 7B); [docs/STREAM_PROTOCOL.md](docs/STREAM_PROTOCOL.md) |
| `POST /v1/auth/register` | no | `{name, email, password}` → 201 (`EMAIL_TAKEN`, 10/min per IP) |
| `POST /v1/auth/login` | no | form `username` + `password` → tokens (20/min per IP, 5/min per email); header `X-Installation-ID` ties the login to the app installation (Phase 7B) |
| `POST /v1/auth/refresh` | no | `{refresh_token}` → a new pair (rotation, reuse detection) |
| `POST /v1/auth/logout` | no | `{refresh_token}` → 204; removes that installation's device (Phase 7B) |
| `GET /v1/me` · `PATCH /v1/me` | yes | your account; change your name |
| `GET /v1/me/watchlist` | yes | your coins in your order (Phase 6A); every change below answers with this list |
| `PUT /v1/me/watchlist/{id}` · `DELETE …/{id}` | yes | star (201 new / 200 already; `{"position": "TOP"}` optional) · unstar (200 always); `WATCHLIST_FULL` at 200 |
| `POST /v1/me/watchlist/{id}/move` | yes | `{"afterCoinId": "ethereum" \| null}`; `NOT_IN_WATCHLIST` |
| `POST /v1/me/watchlist/import` | yes | the phone's local stars at first sign-in; idempotent; `imported`, `alreadyThere`, `skipped` |
| `POST /v1/me/portfolio/transactions` | yes | a BUY / SELL / TRANSFER_IN with the phone's UUID (Phase 6B): 201 · 200 a retry · `INSUFFICIENT_BALANCE`, `TRANSACTION_ID_TAKEN` (409) |
| `GET /v1/me/portfolio/transactions[/{id}]` | yes | the ledger, newest first, `?coinId=&limit=&cursor=` (keyset pages) |
| `PATCH` · `DELETE /v1/me/portfolio/transactions/{id}` | yes | only what changed · soft delete (204, idempotent); both re-check the balance |
| `POST /v1/me/portfolio/import` | yes | the phone's holdings at first sign-in, each a BUY; idempotent |
| `GET /v1/me/portfolio?currency=` | yes | positions: FIFO cost basis, realized / unrealized P/L, allocation, 24 h change |
| `GET /v1/me/portfolio/history?range=&currency=` | yes | the value over time (`1D`…`ALL`), cached until the next bucket |
| `GET /v1/me/alerts` · `POST …` | yes | your price alerts (Phase 7A): `PRICE_ABOVE` / `PRICE_BELOW` (`price` + `currency`), `CHANGE_UP` / `CHANGE_DOWN` (`percent`); 201 · 200 a retry · `ALERT_ID_TAKEN`, `ALERTS_FULL` (50) |
| `GET` · `PATCH` · `DELETE /v1/me/alerts/{id}` | yes | one alert; a new target or `status: ACTIVE` arms it again; `PAUSED`; delete is 204 always |
| `GET /v1/me/notifications?limit=&cursor=` | yes | what your alerts said, newest first, + `unreadCount`; `POST …/{id}/read`, `POST …/read-all` |
| `GET /v1/me/devices` · `PUT …/{installationId}` · `DELETE …/{installationId}` | yes | where you're logged in and where alerts are pushed (Phase 7B): `{platform, pushToken, appVersion, osVersion, locale, timeZone}`; idempotent; the token is never echoed |
| `GET /v1/me/settings` · `PATCH …` | yes | `{currency: USD/EUR/GBP/JPY, appearance: SYSTEM/LIGHT/DARK}`; send only what changed |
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
    router.py                  /v1: auth, me, market, fx, watchlist, settings, portfolio, alerts
    deps.py                    get_current_user (JWT), the services
    openapi_errors.py          every error a route can return, documented in /openapi.json
    routes/
      market.py                GET /v1/market/coins[/{id}], /quotes: ready-made bytes, ETag / 304, public caching
      health.py                /health, /ready (+ Redis and the market's heartbeat)
      auth.py, me.py           ported from FlagKit
      watchlist.py, settings.py   /v1/me/watchlist, /v1/me/settings (Phase 6A)
      fx.py                    GET /v1/fx: the ECB's rates on a day, public and cacheable (Phase 6A)
      portfolio.py             /v1/me/portfolio: the ledger, the import, positions, history (Phase 6B)
      alerts.py                /v1/me/alerts, /v1/me/notifications (Phase 7A)
      me.py                    also /v1/me/devices (Phase 7B)
    cursors.py                 opaque keyset cursors (transactions, notifications)
  core/
    middleware.py              request id + log line; which paths are private
    http_cache.py              content ETags, If-None-Match, 304
    redis_client.py            the API's Redis client (short timeouts) + make_redis() for the ingester
    config.py                  settings from .env
    push.py                    PushMessage, the log sender and FCM (firebase-admin), what an FCM error
                               means (dead token / retry / refused) (Phase 7B, from RoamReady)
    metrics.py                 Phase 8A: the Prometheus registry: counters read at scrape time, histograms
    tracing.py                 Phase 8A: OpenTelemetry (from FlagKit): sampling, the trace through the queue
    gc_tuning.py               Phase 8B: freeze the startup heap, a larger young generation (measured)
    database.py, exceptions.py, logging.py, rate_limit.py, security.py, clock.py, db_errors.py   (ported)
  domain/
    money.py                   THE money rules: text <-> Decimal, NUMERIC(38, 18), the 28-digit trap,
                               upstream amounts (Phase 3)
    fractional_index.py        sort keys with room between any two: the watchlist's order (Phase 6A,
                               ported from RoamReady)
    ledger.py                  Phase 6B, pure: FIFO lots, realized / unrealized P/L, the balance at
                               every moment
    alert_book.py              Phase 7A, pure: every watched alert sorted per coin and currency; a
                               price finds what it fires by binary search; hysteresis; versions
    alert_messages.py          a firing's title, body and data ("Bitcoin above €65,000")
  integrations/                the outside world (Phase 3)
    http.py                    one way to build an HTTP client: User-Agent, timeout, certifi
    rate_limit.py              a token bucket in Redis shared by every process (+ "blocked until" on 429)
    coingecko.py               /coins/markets and /simple/price; floats parsed as Decimal
    coinbase.py                Coinbase's product list, one product's last trade, its candles (REST)
    frankfurter.py             the ECB's reference rates, any range in one call (Phase 6A)
  market/                      the live market, shared by the ingester (writes) and the API (reads)
    ticks.py                   Tick + the MarketFeed interface
    simulated_feed.py          the apps' random walk, ported from Android
    coinbase_feed.py           Coinbase's WebSocket: subscribe, heartbeats, watchdog, backoff, gaps (Phase 3)
    polling_feed.py            CoinGecko every 60 s, for every coin (Phase 3)
    combined_feed.py           several feeds as one stream (Phase 3)
    sources.py                 which Coinbase product is which coin (by the current symbol)
    freshness.py               when a quote is stale, per source
    state.py                   MarketState: latest quote per coin, conflation, primary/fallback,
                               the bad-tick filter, 15 s re-sends
    snapshot.py                Redis: the snapshot, the seq, the term (fencing), the batch channel (Lua)
    candles.py                 Phase 5, pure: buckets, the minute builder and its merge rule, the
                               exchanges' candle formats, the chart ranges and windows
  ingester/                    the `ingester` process: python -m app.ingester
    leader.py                  who leads: the advisory lock, the blocked standby, the term, the watchdog
    engine.py                  what the leader does: feed -> state -> Redis (250 ms) + PostgreSQL (5 s)
    feeds.py                   which feeds to run (MARKET_FEED): simulated, or Coinbase + CoinGecko
    quote_store.py             the leader's PostgreSQL reads and its never-backwards upsert
    candle_store.py            the leader's minute upsert (the merge rule in SQL), the 24 h reference,
                               the partition guard (Phase 5)
    alerts.py                  the alert engine (Phase 7A): every new price -> the book; flush every
                               250 ms, sync every second, reload in pages every 10 minutes
    alert_store.py             its statements: the full load in pages, the sync, ONE statement that
                               fires alerts and writes their notifications (+ the push outbox), re-arming
    announcer.py               after each flush: PUBLISH ct:alerts:fired (the stream) + queue the push
                               job (the worker); failures only counted: the sweeper covers them (Phase 7B)
    metrics.py                 Phase 8A: the market, alerts, feeds and leadership for Prometheus (:9101)
    __main__.py                standby -> leader -> standby, signals
  stream/                      GET /v1/ws, the live stream to the apps (Phase 4)
    protocol.py                the messages, close codes and parsing rules (pure)
    hub.py                     one Redis subscription + the market in memory per process; fan-out,
                               gaps and resyncs, stale pushed, the drain
    session.py                 one phone: a receiver, a sender (the only writer: pace, heartbeat,
                               slow consumer, max age), the limits; `auth` and its expiry (Phase 7B)
  worker/                      the `worker` process: python -m app.worker (arq, Phase 3)
    __init__.py                the jobs and their schedule: catalogue every 5 min, sources every 30 min;
                               candles: partitions daily, sync every 5 min, roll-ups every minute,
                               sparklines hourly (Phase 5); pushes: a job per flush, the sweeper every
                               5 s, stale devices daily (Phase 7B)
  models/
    base.py                    Base, naming convention, Money = NUMERIC(38, 18)
    coin.py                    coins (text ids, never deleted, + market_data_at) + quotes_latest (+ seq,
                               received_at) + coin_sources (Phase 3) + the term sequence
    candle.py                  candles_1m (partitioned by day), candles_1h, candles_1d, candle_sync (Phase 5)
    account_data.py            watchlist_items, user_settings, fx_rates (Phase 6A)
    portfolio.py               portfolio_transactions (the ledger) + portfolios (lock + version) (Phase 6B)
    alert.py                   price_alerts (status, armed, version) + notifications (Phase 7A), which
                               are also the push outbox: push_state, attempts, next_at (Phase 7B)
    device.py                  devices: one per app installation, its FCM token (Phase 7B)
    user.py, refresh_token.py, rate_limit.py   (ported)
  schemas/
    common.py                  camel_case (not Pydantic's), DecimalText / DecimalTextIn, UtcDateTime
    market.py                  CoinResponse, QuoteResponse, MarketCoinsResponse, MarketQuotesResponse
    account.py                 the watchlist, settings and FX shapes (Phase 6A)
    portfolio.py               transactions, the import, positions, history (Phase 6B)
    alerts.py                  alerts and notifications (Phase 7A)
    devices.py                 the device registration (Phase 7B)
    auth.py, errors.py, health.py
  services/
    market_view.py             the API's market: catalogue every 10 s, prices from Redis, built once per batch
    market_service.py          the per-request door to it
    market_seed.py             load + check the seed, insert what's missing
    catalogue_refresh.py       CoinGecko -> coins: renames by id, the last good data kept (Phase 3)
    sources_refresh.py         Coinbase's products -> coin_sources; a human's "off" sticks (Phase 3)
    candle_partitions.py       the minute partitions: created ahead, dropped after 14 days (Phase 5)
    candle_sync.py             the exchanges' minutes (final), first-run history, CoinGecko fills,
                               roll-ups, sparklines, cache generations (Phase 5)
    chart_service.py           charts: one GROUP BY, cached in Redis until the next bucket (Phase 5)
    watchlist_service.py       star, unstar, move, import; one writer per person; rebalancing (Phase 6A)
    settings_service.py        defaults without a row; upsert only the fields sent (Phase 6A)
    fx.py                      refresh from the newest day; the rate on or before a day (Phase 6A)
    portfolio_service.py       the ledger's writes (one writer per person), the report in a currency,
                               provisional rates made final (Phase 6B)
    portfolio_history.py       the value over time: one SQL statement, cached with two versions (Phase 6B)
    alert_service.py           alerts and notifications: the API writes, the ingester watches (Phase 7A)
    device_service.py          devices: register (the token moves), list, remove, stale (Phase 7B)
    push_delivery.py           the outbox: claim (a lease), push, record every outcome in one statement,
                               expire, give up; summaries (Phase 7B)
    auth_service.py, me_service.py   (ported)
  repositories/                users and refresh tokens (ported)
alembic/                       migrations (async env)
scripts/
  seed_demo_data.py            the 32 coins + demo@cryptotracker.app
  measure_ingester.py          Phase 2: CPU per tick rate, takeover silence
  measure_feed.py              Phase 3: the real market's lag, sources, CPU, CoinGecko calls
  measure_stream.py            Phase 4: thousands of phones: age at the phone, memory, CPU, storms
  measure_candles.py           Phase 5: a million candles: chart build vs cached, pruning, writes, roll-ups
  measure_account_data.py      Phase 6A: the watchlist, settings and FX over real HTTP (a running API)
  measure_portfolio.py         Phase 6B: 10,000 transactions: the report, writes, the lock, history
  live_portfolio.py            Phase 6B: the portfolio over real HTTP at live prices (the demo account)
  measure_alerts.py            Phase 7A: 100,000 alerts: the book per price, the statements, latency
  live_alerts.py               Phase 7A: alerts against the real market (the demo account)
  measure_push.py              Phase 7B: the outbox next to 1,000,000 rows, delivery cost, price -> push
  live_push.py                 Phase 7B: the three processes at live prices: stream and push latency,
                               the summary, logout (the demo account)
  check_fcm.py                 Phase 7B: does the Firebase key work (dry run, or one real push)
  chaos_streams.py             Phase 8A: thousands of phones held while the system is broken on purpose
  fuzz_api.py                  Phase 8B: Schemathesis on every operation (single + stateful passes)
  fuzz_baseline.json           Phase 8B: the 11 business-rule refusals we read and accepted
  load_final.py                Phase 8B: the open-loop load test: the apps' screens at scheduled rates
  export_ledger_vectors.py     Android 7A: runs the real FIFO over 312 ledgers, writes the JSON the app
                               replays (the phone's ledger must agree to the last digit)
tests/
  conftest.py                  test database + Redis 3, frozen clock, clients, `market`, `make_lock`
  fixtures/contract/           the example bodies the apps will decode (7A)
  fixtures/upstream/           Coinbase's real feed (10 s) and product list, CoinGecko's answers (recorded)
  test_money.py                the money format, incl. Hypothesis over every storable amount
  test_simulated_feed.py, test_market_state.py, test_snapshot.py, test_leader.py, test_engine.py, test_market_live.py
  test_coinbase_feed.py        the recording replayed + a fake exchange that drops, goes silent, loses trades
  test_coingecko.py, test_catalogue_refresh.py, test_live_market.py (the engine with both fakes)
  test_live_upstreams.py       the real services, only with LIVE_TESTS=1
  test_candles.py              Phase 5, pure: buckets, the merge rule (Hypothesis), formats, windows
  test_candle_store.py, test_candle_sync.py   the leader's writes; the worker's jobs against fake exchanges
  test_charts.py               every range, the cache and its generations, single flight, Redis down
  test_fractional_index.py     the sort keys (from RoamReady), Hypothesis, the database's collation
  test_watchlist.py, test_settings.py, test_fx.py   Phase 6A: idempotency, order, import, locks, rates
  test_ledger.py               Phase 6B, pure: FIFO, fees, oversells at any moment, Hypothesis properties
  test_portfolio.py            Phase 6B: retries, the race, currencies, provisional rates, import, history
  test_alert_book.py           Phase 7A, pure: the ladders, hysteresis, versions, Hypothesis vs brute force
  test_alerts.py               Phase 7A: the API, and the engine: once, races, stale / seed prices, euros
  test_devices.py              Phase 7B: the device rules, login takes a phone over, logout, stale
  test_push.py                 Phase 7B: the outbox: summaries, dead tokens, retries, leases, expiry,
                               two sweepers, a late worker; a price to a push through the engine
  test_stream_alerts.py        Phase 7B: auth, alerts only to their owner, sign out, expiry (real uvicorn)
  test_stream_protocol.py, test_stream_hub.py
  test_stream_live.py          a real uvicorn + real WebSocket clients: pace, gaps, Redis blips,
                               a slow consumer, the drain, the 7 stream contract fixtures
  test_market_seed.py, test_market_api.py, test_contract.py
  test_auth.py, test_errors_and_health.py   (ported)
  test_metrics.py              Phase 8A: every metric moves when it should; route templates; readers
  test_tracing.py              Phase 8A: a request's trace; the firing -> worker -> FCM trace; privacy
  test_deploy_config.py        Phase 8A: the nginx / Compose / Prometheus rules the findings produced
  test_fuzz_findings.py        Phase 8B: each REST fuzz finding as a test (numbers as dates, 5e27 %)
  test_stream_fuzz.py          Phase 8B: the stream protocol fuzzed: parser, a model of a conversation,
                               concurrent churn and the hub's indexes left empty
Dockerfile, .dockerignore      Phase 8A: one image for every process, non-root
docker-compose.yml             Phase 8A: the whole system: two networks, internal-only names, budgets
deploy/
  nginx/nginx.conf             the front door: REST upstream + the stream's own (least_conn, max_fails=0)
  prometheus/prometheus.yml    every replica of every process, every 5 s
  prometheus/alerts.yml        the 15 rules: no leader, feed lag, stale market, phones behind, pushes...
  ec2/                         AWS EC2: setup_server.sh, deploy.sh, run.sh, systemd units (API, ingester,
                               worker), Nginx files, secrets template
docs/
  ROADMAP.md, API_CONTRACT.md, PHASE_N_SUMMARY.md, LEARNING_NOTES.md
```

---

## The Three Processes

```text
   Coinbase  wss://ws-feed.exchange.coinbase.com      CoinGecko  /simple/price (every 60 s)
        | trades + heartbeats (~50 a second)              | every coin, one call
        v                                                 v
        ingester A (LEADER, term 53)                 ingester B (STANDBY)
        CoinbaseFeed + PollingFeed -> MarketState    blocked in pg_advisory_lock(K)
          |  every 250 ms: what moved                (woken by PostgreSQL when A's
          v                                           connection ends)
   Redis  ct:market:quotes (hash) + seq + term + heartbeat
          PUBLISH ct:market:batches {"seq": 1762, "quotes": [...]}
          |  every 5 s
          v
   PostgreSQL quotes_latest (the durable copy)

        api ×N:  catalogue (PostgreSQL, every 10 s) + prices (Redis, per request)

        worker:  CoinGecko /coins/markets -> coins            (every 5 min)
                 Coinbase /products       -> coin_sources     (every 30 min, and after a rename)
                 the leader re-reads both every 60 s and rebuilds its feeds if they changed

   Price alerts (Phases 7A + 7B), from a fresh price to the phone:

        leader: price -> AlertBook (3.5 µs) -> every 250 ms ONE statement: alerts fired +
                notifications written (push_state PENDING)
          |-- PUBLISH ct:alerts:fired --> api ×N hubs --> that person's signed-in sockets: `alert`
          '-- arq push_alerts_job(ids) --> worker: claim -> FCM -> SENT / SKIPPED / retry / FAILED
                                           sweeper every 5 s: whatever the job missed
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

**Phase 3: real market data**
- **Coinbase Exchange's feed, not Advanced Trade's.** It has per-product sequence numbers, `open_24h`, trade ids and a per-product heartbeat with `last_trade_id`: everything the out-of-order, missed-trade and quiet-coin rules need. Advanced Trade gives a ready-made 24 h percentage but per-connection sequences and no trade ids. Both are public, with no account.
- **CoinGecko for every coin, not only the 6 Coinbase lacks.** It's the same single call, and it makes CoinGecko everyone's fallback for free.
- **Sources matched by the CURRENT symbol**, recomputed by the worker, with `enabled = false` as a human override that sticks. Ids never change.
- **Repeats and 15 s re-sends**, so `stale` means "we don't know", never "nobody traded".
- **A bad-tick filter with confirmation**, protecting only fresh prices: a real crash shows after one more tick, a fat finger never shows.
- **Floats parsed as Decimal at the boundary** (`parse_float=Decimal`), polled prices at 8 significant digits.
- **The CoinGecko budget in Redis**, shared by every process and failing open; a 429 blocks everyone.
- **Real beats pretend:** a Coinbase or CoinGecko price always replaces a `seed` or `simulated` one, whatever the times, because a pretend price's time says when we wrote it, not when the market was there.
- **Close timeouts are short (1 s):** a dead exchange never answers our close frame, and the library's 10 s default would hold up every reconnect.
- **Feeds rebuilt in place** when coins or sources change: the worker's changes go live within a minute, with no restart and no leadership change.
- **arq for the worker**, as planned: the same Redis, unique cron runs, room for Phase 5–7's jobs.

**Phase 4: the live stream**
- **A plain WebSocket with a written protocol**, not Socket.IO or SSE: the phone talks too (which coins, how often), and both apps' HTTP clients speak WebSocket already.
- **Subscribe replaces, never adds:** the phone sends the coins on its screen; every subscribe returns a full snapshot, so there's no bookkeeping that can drift.
- **The hub keeps the whole market in memory:** subscribe-then-read once per process, then a phone's subscribe is a synchronous join with no gap, and a reconnect storm costs no Redis reads.
- **Conflation by a set of changed coins:** memory per phone is bounded by the catalogue, however slow the phone.
- **One writer per connection:** a snapshot can never be overtaken by an older update.
- **Slow consumers are evicted** after a 10 s send, with their own close code; nobody else waits.
- **A Redis blip keeps the phones connected:** the hub repairs itself from the snapshot.
- **The drain runs before uvicorn's shutdown,** because uvicorn closes WebSockets itself (measured: 1,383 reconnects in one second without this, 245 with it).
- **Compression stays on:** 9× fewer bytes for phones, for ~40 KB of memory per connection.

**Phase 5: candles and charts**
- **Candles from the prices the market accepted,** built in the leader's memory and written every 5 s: one upsert of ~32 rows, whatever the trade rate. Partial minutes MERGE (earlier open, later close, max, min, sum), so writes in any order give the same candle.
- **Provisional, then final:** every 5 minutes Coinbase's own minutes replace ours (its ticker channel batches trades under load) and fill any gap. The leader never changes a final minute. Measured live: our close matched the exchange's in 100 % of minutes, our open in 94 %.
- **Minutes in daily partitions, 14 days;** hours and days in plain tables, forever. Partitions are created ahead by the worker AND checked by the leader before writing a new day: a failed INSERT would cost it the leadership.
- **Roll-ups recompute a sliding window,** idempotent, reporting only rows that really changed (`IS DISTINCT FROM`).
- **First-run history** from Coinbase (hours for a month, every day since listing) and CoinGecko (its 365 days), resumable within a time budget, four coins at a time, under a rate budget shared through Redis, one run at a time (an advisory lock). Only with the real market.
- **Charts show closed buckets only** and are cached until the next one closes (`nextUpdateAt`), with per-table cache **generations** for when the past changes. ALL's buckets end at yesterday's midnight.
- **One 24 h change for every source:** our own price 24 hours ago, from the minute candles.
- **Sparklines from our hourly candles** once a week of them exists; CoinGecko's stops overwriting them (`sparkline_source`).

**Phase 6A: your watchlist, settings and currencies**
- **Star is `PUT /me/watchlist/{coinId}`,** with (user, coin) as the primary key: a retried request can't make a duplicate. Unstar succeeds even when there's nothing to remove.
- **The order is yours, stored as fractional keys:** a move writes one row; a list is re-keyed only when keys grow long or two are equal. New stars go to the end (iOS's way), or to the top on request (Android's newest-first).
- **The API never sends the sort keys:** every change answers with the whole list in order, and the phone replaces its copy.
- **One writer per person,** by locking the user's row for each change.
- **Settings sync the currency and appearance;** the tick interval stays on the device. No row until the first change; a PATCH writes only the fields sent.
- **Real currency conversion** from the ECB's daily reference rates (Frankfurter, free, no key), fetched hourly by the worker; "the rate on or before a day" for weekends; `stale` when the source can't be reached. Measured live: 0.24 % from Coinbase's own BTC-EUR price, where the old "€ sign on the dollar price" was 7 % off.
- **"Latest per currency" as one index probe each** (`LATERAL … LIMIT 1`), not `DISTINCT ON` (which sorted the whole table: 12.6 ms → 2.0 ms).

**Phase 6B: the portfolio ledger**
- **A ledger, not holdings:** transactions are the truth; positions, cost basis and profit are computed from them (`app/domain/ledger.py`, FIFO), so they can't disagree with the history.
- **Ids made on the phone:** a retried create with the same id and content answers 200 with the stored row; a used id (even deleted: soft delete) can't be reused.
- **Never below zero, at any moment:** every sale, edit and delete of an inflow replays the coin's ledger; a back-dated sale or a deleted buy that a later sale needed is a 409.
- **One writer per person**, via one upsert on the `portfolios` row that both locks and bumps the cache version. The race test (two phones selling the same coin) fails without it.
- **Each transaction keeps its day's rate:** costs convert at their own day's rate, values at today's. A euro buy entered before the ECB's daily publication gets the previous day's rate and is made final by the worker within the hour (portfolio rows locked first, so it can't deadlock).
- **The value history in one SQL statement:** a running sum per coin over transactions merged with the chart's moments, a bounded price probe (the minute partitions are pruned: 4 of 18 opened), cached until the next bucket and stamped with the ledger's version and the candles' generations.
- **Rates for 10,000 transactions are read once**, not probed per row (72 ms → 6.7 ms of SQL): the opposite choice to 6A's, for the same reason.
- **Money is text, percentages are numbers,** across the whole API.

**Phase 7A: price alerts**
- **The leader checks every alert at every fresh price,** in memory: per coin and currency the armed targets are sorted, and a price fires the prefix at or below it (binary search). An armed target that is now passed was crossed, so a jump over several targets fires them all, and fired alerts leave the list.
- **Decide in memory, confirm in the database:** a flush every 250 ms writes all of a moment's firings in ONE statement (a data-modifying CTE) that marks the alerts fired only `WHERE version = <seen> AND status = 'ACTIVE' AND armed` and writes notifications only for those. Edited, paused or deleted meanwhile: not fired. That WHERE is the exactly-once guarantee, for any number of leaders, retries or stale copies.
- **Every write bumps the version;** the in-memory book never accepts an older one, so updates may arrive in any order.
- **The API's changes arrive by polling the database every second** (0.2 ms), re-reading a 10 s overlap: nothing to lose, works with Redis down. (The plan said "through Redis".)
- **Never from stale or seed prices:** loaded prices are checked only while fresh; a price that arrives already stale (a replay) is skipped. After an outage, the first fresh price is checked once.
- **Repeating alerts re-arm past a margin** (0.5 % of the price, 1 point of a percentage), so a price wobbling on the line notifies once.
- **Prices in the alert's own currency** at today's rate (Phase 6A's rates, refreshed every minute in the leader).
- **The full reload goes in pages of 5,000** on an index in page order: the leader's one connection is never held for long (the lock check gives up after 2 s).

**Phase 7B: the alert reaches the phone**
- **The notification row is the outbox.** The firing statement writes it `PENDING`, so "fired" and "will be pushed" commit together: no firing is ever lost to a crash between two writes, and there's no second table to keep in step.
- **A fast path and a safety net:** after each flush the ingester queues a push job with the new ids (median price → FCM called 214 ms, measured); a sweeper every 5 s takes any row still `PENDING` whose time came (lost message, Redis down, a worker killed mid-send). The announcement is a hint; the row is the truth.
- **Claims are leases:** `SENDING` until `push_next_at` (60 s). A dead worker's rows go again after it (at least once; the collapse key makes the phone show it once). A late worker can't overwrite what someone else recorded: the record is `WHERE push_state = 'SENDING'`.
- **No transaction stays open while FCM answers:** claim and commit, call FCM, then record every outcome in ONE statement (`unnest`), so 2,000 rows are one round trip.
- **Several alerts in one delivery are one push** ("4 price alerts"), so a crash buzzes the phone once.
- **Old news isn't pushed:** a notification not delivered within 10 minutes is `EXPIRED` (it's still in the list); after 5 attempts `FAILED`.
- **Devices are app installations,** keyed by an id the app makes. One person per installation: logging in takes it over (older sessions on it revoked, someone else's device row deleted), so a shared phone never shows the previous person's alerts. Logout deletes the device. One installation per token.
- **The stream signs in with `auth`, optional and any time,** checked once (a JWT and the account). The connection signs itself out when the token expires (`auth_expired`): a socket can't outlive its permission.
- **Alerts on the stream are never conflated:** quotes are a state (only the latest matters), alerts are events (each one counts).

**Phase 8A: running it like production**
- **One image, every process;** the command differs. Non-root, and no `.env` or `secrets/` inside it.
- **Two networks:** the API and Redis can't reach the internet at all; only the ingester (exchanges) and the worker (CoinGecko, FCM) can. A service on both networks is reached by a name that exists on `internal` only (`db.internal`): by the plain name, cutting the ingester's internet cut its database.
- **The stream has its own nginx upstream** with `max_fails=0` and `least_conn`. A WebSocket probe never finishes, so a replica marked down after one refused connect was never let back (measured: 11 of 4,000 phones in after 40 s, both replicas idle).
- **Metrics cost the price path nothing:** counters the code already kept are read at scrape time; histograms are observed once per batch or message. Labels are route templates, never paths.
- **One trace through the queue:** the ingester puts the W3C `traceparent` in the push job's arguments, and the worker's span continues it. `alerts.fire` is always kept; everything else 1 in 10.
- **Compression stays on:** 8.6× less traffic for about 50 KB more memory per socket (measured).

**Phase 8B: fuzzing and the final load test**
- **Strict at the boundary:** a moment is ISO text with a zone, a day is `YYYY-MM-DD`, a switch is `true`/`false`. Pydantic's lax mode turned `0` into 1970 and `1765000000` into a real date in 2025; convenience at an API boundary is a bug that stores itself.
- **Bounds live in the type, not the code:** `PercentIn` says `0.01..1000`, so a 5×10²⁷ percentage is a 422 before any rounding runs (it was a 500), and the schema tells the apps the truth.
- **A reviewed baseline:** business rules JSON Schema can't express are written down with their reason (`fuzz_baseline.json`); anything new still fails the fuzz.
- **The stream is fuzzed with a model, not a schema:** a conversation can't be described by OpenAPI; an independent model predicts every answer and a barrier ping marks where each answer ends.
- **The garbage collector is tuned, by measurement:** full collections stopped each replica for ~200 ms every ~12 s under load. Freezing the startup heap halved each pause; a young generation of 20,000 (instead of 2,000) removed them: none in 75 s of load. Exported as `ct_gc_pause_seconds`, alerted as `GcPausesLong`.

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

**Phase 3**

21. With `MARKET_FEED=live`, watch `redis-cli -n 1 subscribe ct:market:batches` for a minute. Which coins appear most often, and which only every ~15 s? Why do the quiet ones appear at all?
22. Turn off Wi-Fi for 90 seconds while the ingester runs. Read its log: when does the watchdog fire, how do the reconnect delays grow, and when does `"source"` change to `coingecko`? Turn Wi-Fi back on: what takes Bitcoin back?
23. In `tests/test_coinbase_feed.py`, change the fake exchange's `silent` script to send a heartbeat every 0.1 s. Why does the watchdog test now fail, and what does that tell you about what the watchdog really checks?
24. `UPDATE coin_sources SET enabled = false WHERE coin_id = 'ethereum' AND venue = 'coinbase';` Within a minute, what does the leader log, and where does Ethereum's price come from? Run the worker again: does it turn the row back on?
25. Set Render's symbol back: `UPDATE coins SET symbol = 'RNDR' WHERE id = 'render-token';` Start the worker. Follow Render through the catalogue refresh, the sources refresh and the leader's rebuild.
26. In a Python shell, compare `json.loads('{"p": 3.210821887336593e-06}')` with `json.loads(..., parse_float=Decimal)`. Then multiply each by 10,000,000 SHIB. Which one would you put in a portfolio?
27. Call CoinGecko three times quickly with `COINGECKO_CALLS_PER_MINUTE=2` (in a shell, with `make_coingecko_client`). What does the third call raise, and how long does it say to wait? Start a second shell: is its budget separate?
28. In `app/market/state.py`, change `JUMP_FLOOR` to `0.001` (0.1 %) and run `tests/test_market_state.py`. Which tests fail? What would a 0.1 % floor do to Bitcoin's price on a busy day, and why does a seed price from yesterday never trip the filter at all?
29. Look at `matic-network` in `coins` (`rank`, `market_data_at`) and in `/v1/market/coins/matic-network` (`stale`). Would you delist it, and what would the apps show for a user who holds MATIC?
30. Run `python -m scripts.measure_feed --seconds 60`. Where does the lag between Coinbase's trade and a subscriber come from, and how much of it is our 250 ms batching?

**Phase 4**

31. Connect with `python -m websockets ws://127.0.0.1:8016/v1/ws`, subscribe to `["bitcoin"]` at 1000, then at 5000. Count the `quotes` per minute. How many batches does each message stand for?
32. Subscribe, then send `{"type": "unsubscribe"}`. What arrives every 15 s, and why does the server send it at all?
33. In `QuoteHub.subscribe()`, add `await asyncio.sleep(0)` in the middle (make it async). Which test fails, and what could a phone miss?
34. Stop the ingester for 70 s while a phone is subscribed. What does the phone receive at 60 s, with no new price at all?
35. While a phone is subscribed, run `redis-cli -n 1 CLIENT KILL TYPE pubsub`. Does the phone notice? Read the API's log.
36. Remove the `asyncio.timeout(...)` around `send_text` in `StreamSession.send` and run `test_a_slow_consumer_is_closed_and_never_slows_the_others`. What happens to the slow phone's task, and to the healthy one?
37. In `drain_streams_on_exit`, call `previous(signum, frame)` right after `drain()` (FlagKit's order). Run `python -m scripts.measure_stream --storm term` and compare the busiest second.
38. Run `measure_stream` with `--deflate on` and `--deflate off`. Is 41 KB per phone worth 15 MB → 1.6 MB an hour? At what number of phones would you change your mind?
39. Send 25 pings as fast as you can. Which close code do you get, and what should an app do after it?
40. Why does `quotes` carry the hub's `seq` and not the seq of the batch that last moved one of the phone's coins? What does a phone know after receiving seq S?

**Phase 5**

41. Run the ingester for 3 minutes, then `SELECT * FROM candles_1m ORDER BY bucket_start DESC LIMIT 5;`. Why do `open_at` and `close_at` exist, and which rule uses them?
42. In `save_candles`, replace the `case(...)` for `open` with `new.open`. Which test fails, and what would a takeover do to a chart?
43. `EXPLAIN SELECT * FROM candles_1m WHERE coin_id = 'bitcoin' AND bucket_start >= now() - interval '1 day';` How many partitions does it open? Now try `WHERE bucket_start::date = current_date`: why can't the planner prune?
44. Drop tomorrow's partition, then wait for midnight UTC with the ingester running (or move the frozen clock in a test). Who creates it, and what would happen if nobody did?
45. With `MARKET_FEED=live`, run the worker and read its "Candle sync" lines. How many minutes were filled, quiet, corrected and confirmed? Why are there corrections at all, and why is a quiet minute not a gap?
46. Ask for `range=1D` twice. Compare `nextUpdateAt` with `Cache-Control: max-age`. What happens in Redis (`redis-cli -n 1 ttl ct:chart:bitcoin:1D`)?
47. `redis-cli -n 1 incr ct:candles:gen:1m:bitcoin` then ask for `LIVE` and `7D`. Which one is rebuilt, and why only that one?
48. Fire 100 requests for the same expired chart at once. How many `date_bin` queries reach PostgreSQL from one process, and from two?
49. Compare Bitcoin's `change24hPct` with Coinbase's own `open_24h` (`curl https://api.exchange.coinbase.com/products/BTC-USD/stats`). Why might they differ by a little, and which one is the same for every source?
50. Why is the ALL chart's last bucket anchored to yesterday instead of to a fixed origin? Draw both for a coin listed 300 days ago.

**Phase 6A**

51. Star Bitcoin twice with `curl -X PUT`. What status codes come back, and which database constraint makes the second one harmless?
52. Star five coins, then `SELECT coin_id, position FROM watchlist_items ORDER BY position;`. Move the last one to the top. How many rows changed?
53. Run `key_between("V", "W")`, then keep inserting between "V" and the new key. How long until the service rebalances, and what does it write when it does?
54. Why does the API answer every watchlist change with the whole list instead of "ok"? What would the phone have to do otherwise?
55. Comment out `_lock()` in `WatchlistService` and run `tests/test_watchlist.py`. Which test fails, and what did the two "phones" write?
56. `PATCH /v1/me/settings` with `{"currency": "EUR"}` from one client and `{"appearance": "DARK"}` from another at the same time. Why do both survive? Which SQL makes that true?
57. `GET /v1/fx?date=2025-12-25`. Which day's rates come back, and why?
58. Run both queries of the Phase 6A summary's first finding with `EXPLAIN ANALYZE`. Why does one sort 12,648 rows and the other read 3?

**Phase 6B**

59. Work FIFO by hand: buy 1 BTC at 30,000 (fee 10), buy 1 at 40,000, sell 1.5 at 50,000 (fee 5). Check your realized profit and cost basis against `GET /v1/me/portfolio`.
60. Buy 1 BTC, sell 1 BTC a day later, then try to delete the buy. What comes back, and which function decided?
61. Send the same `POST /me/portfolio/transactions` body twice, then once more with a different amount. Which status codes, and why is the third not a second purchase?
62. In `test_two_phones_selling_at_once_cannot_both_win`, comment out `await self._lock()` in `create`. What does the ledger end at? Why does the test need the 0.2 s pause to fail reliably?
63. Record a euro purchase dated last Saturday. Which day's rate does it get (`rateDate`)? Will the worker ever change it? Why not?
64. Read `HISTORY_SQL`. For 3 coins and 168 moments, how many marker rows does `events` add, and what does the running sum equal at each one?
65. Remove the `c.bucket_start > held.at - CAST(:lookback AS interval)` line and run `scripts/measure_portfolio.py`. How many minute partitions does the 1D query open now?
66. The Phase 6B summary's first finding went the opposite way from Phase 6A's. State the rule that explains both.

**Phase 7A**

67. Make "above" alerts at 101, 102 and 110 in a Python shell with `AlertBook`, then check prices 100, 105, 105, 110. Which call fires what, and why does the second 105 fire nothing?
68. In `FIRE_SQL`, remove `AND a.version = f.version`. Which test fails, and what would a person who just moved their alert to a new price experience?
69. Make a repeating "above" alert just over the live Bitcoin price with `scripts/live_alerts.py`'s numbers. How far must the price fall before it can fire again? Where is that number?
70. Create an alert that is already met (above a price lower than today's). How long until `GET /me/notifications` shows it? Which two timers add up to that?
71. Delete an alert while the ingester runs. Why does the ingester still hold it, and when does it let go? (Two answers.)
72. Set `LOAD_PAGE_SIZE` to 100,000 and run `scripts/measure_alerts.py`. How long is the leader's connection held? At how many alerts would the lock check (2 s) fail?
73. Change the partial index `ix_price_alerts_active` back to `coin_id` and `EXPLAIN` one page of the full load (without `ANALYZE` first). What does PostgreSQL do for each page?

**Phase 7B**

74. Run the API, the ingester and the worker, register a device with a made-up token, and make an alert that's already met. Find the push in the worker's log and the row's `push_state`, `push_attempts` and `push_note` in psql. Now stop the worker, make another one, wait 15 s, start the worker: what happens, and which job pushed it?
75. Stop Redis while the ingester runs and an alert fires. Is the alert lost? Read `AlertAnnouncer.announce` and say who pushes it, and roughly when.
76. In `RECORD_SQL`, remove `AND n.push_state = 'SENDING'`. Which test fails, and what would a person see?
77. Make four alerts that are all met (four coins), so they fire in the same flush. What does the push say? Why `collapse_key = alerts-<newest id>` and not `alert-<alertId>` for it?
78. Log in on one "phone" (an installation id) as Sara and register the device, then log in as Omar with the same installation id. What happened to Sara's refresh token and her device row, and why is that the right thing on a shared phone?
79. Drop `ix_notifications_push_due` and run `scripts/measure_push.py --history 1000000`. What does each sweep (every 5 s, forever) cost now, and why does a partial index on a column that's NULL for almost every row stay tiny?
80. Connect to the stream, send `auth` with a token made by `create_access_token(user_id, timedelta(seconds=5))`, and wait. Which message comes, and why is the deadline kept in the event loop's clock instead of `time.time()`?

**Phase 8A**

81. Start the Compose stack and open Prometheus's `/targets`. How many targets are there, and on which network are their addresses? Now change `ingester.internal` back to `ingester` in `prometheus.yml`, restart Prometheus, and look again.
82. In `nginx.conf`, point `/v1/ws` back at `upstream api` (with `max_fails=1`) and run the chaos harness with a rolling restart. Read the proxy's log: how many real errors are there, and why does nginx keep answering `no live upstreams`?
83. Run `docker exec <an ingester> python -c "import socket; print(socket.gethostbyname('db'))"` and the same for `db.internal`. Why are they different, and which one breaks when you `docker network disconnect cryptotracker-api_outside <ingester>`?
84. Make an alert that's already met in the Compose stack and find its trace in Jaeger (service `cryptotracker-ingester`, operation `alerts.fire`). How long did the job wait in the queue, and what took the most time?
85. Kill the leading ingester with `colima ssh -- sudo kill -9 <pid>` (the pid from `docker inspect -f '{{.State.Pid}}'`) while the harness runs. How long until the other one leads? Now stop it with `docker stop` instead: does Docker restart it? Why not?
86. Query `histogram_quantile(0.99, sum by (le, source) (rate(ct_feed_lag_seconds_bucket[5m])))` in Prometheus. Why is CoinGecko's number around 30 s, and why would one alert rule for both sources be wrong?
87. Run the harness with and without `--no-compression` and compare each API replica's `process_resident_memory_bytes`. Where do the extra ~50 KB per socket go?
88. Call `GET /v1/me/alerts/<an id>` and find its series in `/metrics` (from inside the network). Why is the label `/v1/me/alerts/{alert_id}` and not the id, and what would happen to Prometheus with ids?

**Phase 8B**

89. Change `executed_at: IsoInstant` back to `AwareDatetime` in `TransactionCreate` and POST a purchase with `"executedAt": 1765000000`. What was stored? Why is that worse than a 500?
90. Run `scripts/fuzz_api.py --examples 50` and open `var/fuzz/`. Remove one entry from `fuzz_baseline.json` and run again: what does the report say, and why must every baseline entry have a reason written next to it?
91. Remove `le=MAX_RISE_PCT` from `PercentIn` and PATCH an alert with `{"percent": 5.07e27}`. Which exception, and why does Pydantic turn a `ValueError` into a 422 but anything else into a 500?
92. In `tests/test_stream_fuzz.py`, remove the barrier ping from `answer_to()`. Why do the tests become flaky rather than simply failing? What does the ping guarantee about the order of answers?
93. Run `scripts/load_final.py` with `--rates 200` twice: once as it is, once after changing it to wait for each answer before sending the next (closed loop). Compare the p99s while one replica is paused (`docker pause`) for 5 s. Which one tells the truth, and why?
94. Start the stack with `COMPOSE_GC_FREEZE=false COMPOSE_GC_YOUNG_THRESHOLD=2000`, hold 4,000 phones and send REST load, then query `increase(ct_gc_pause_seconds_count{generation="2"}[1m])` and `/ ...sum`. Do the same with the defaults. What changed, and why does a request's short life matter to the threshold?
95. Attach Python's sampling profiler to a running replica (`docker exec --privileged -u root <api> python -m profiling.sampling attach --mode cpu -d 20 --sort tottime -l 15 1`). What are the top three functions under load, and which one would you remove first?
