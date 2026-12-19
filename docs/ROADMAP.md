# CryptoTracker API Roadmap

**Project:** the backend for CryptoTracker, a live crypto market, watchlist, portfolio and (new) price alerts app.
- Android app: `~/AndroidStudioProjects/CryptoTracker` (Kotlin Flow showcase, Compose, Hilt, Room, DataStore)
- iOS app: `~/BitFuse/iOS/CryptoTracker` (Combine showcase, SwiftUI, SwiftData, UserDefaults)

**Stack:** async FastAPI, SQLAlchemy 2 with `AsyncSession` and asyncpg, Alembic, PostgreSQL 18 (plain Postgres.app), Redis + arq, pytest. Core (config, logging, error format, auth, plain-ASGI middleware) ported from FlagKit in Phase 1; tracing comes in Phase 8. New library: `websockets` (the client that talks to the exchange).

**Ports (so nothing clashes with the other backends):**
- API: **8016**
- Redis: db **1** (tests use db **3**)
- Docker (Phase 8): PostgreSQL on **5456**, nginx on **8096**, Jaeger UI on **16696**

**Status:**
- Plan **approved on 2026-12-13** with every recommended decision (the list at the end of this file).
- **Phase 1 built** (2026-12-13), waiting for review:
  - foundation and accounts ported from FlagKit, everything under ONE prefix `/v1`; privacy by path (`/v1/me…`, `/v1/auth…` are `private, no-store`);
  - exact money: `NUMERIC(38, 18)`, `Decimal`, shortest exact text on the wire, a strict parser for Phase 6; the 28-digit `Decimal` context trap found and fixed; our own camelCase rule (Pydantic's makes `change24HPct`);
  - `coins` (text ids, never deleted, `is_listed`) + `quotes_latest`, seeded from the apps' 32 coins (iOS's file + Android's fixed SHIB sparkline; the seed check refuses a flat week);
  - `GET /v1/market/coins` and `/coins/{id}`: one SQL statement, nested `quote` (or `null`), content ETag + 304, `public, max-age=5`;
  - `docs/API_CONTRACT.md` + contract fixtures equal to the real output, and a "future" fixture for tolerant readers.

  109 tests (incl. Hypothesis over every storable amount); mutation check 15/16 (the survivor is equivalent). See [PHASE_1_SUMMARY.md](PHASE_1_SUMMARY.md).
  - **Changed in Phase 1:** auth and account routes are `/v1/auth/…` and `/v1/me` (the sketch below had no prefix); the coin column is `is_listed` (delisted coins stay findable by id); the quote is nested in each coin.
- Phase 1 **committed** (`7fc0fa9`, 2026-12-14).
- **Phase 2 built** (2026-12-14), committed as `ea12ff3`:
  - `python -m app.ingester`: leader by advisory lock (the standby blocks in PostgreSQL), terms from `ingester_term_seq` as fencing tokens, a `pg_locks` watchdog;
  - `SimulatedFeed` (Android's walk);
  - batches every 250 ms through one Lua script (snapshot + seq + heartbeat + publish), saves every 5 s that never go backwards;
  - the API reads Redis first and PostgreSQL as the fallback, with documents built (and gzipped) once per batch;
  - `GET /v1/market/quotes`; Redis and market status in `/ready`.

  174 tests, mutation check 29/29. Measured: 1,000 ticks/s = 4.7 % of a core; takeover after `kill -9` = 57 ms of silence (normal 50 ms), seq consecutive and prices continuous. Found: iOS's 0.0001 price floor (SHIB +315 % on its first tick), and a graceful-stop crash (fixed). See [PHASE_2_SUMMARY.md](PHASE_2_SUMMARY.md).
  - **Changed in Phase 2:** `quotes_latest` has `quoted_at` (the sketch's `exchange_time`), `received_at` and `seq`. The seq numbers market BATCHES, not single ticks. Gzip arrived here (Phase 1 had left it for the prepared snapshot).
- **Phase 3 committed** (`088199b`, 2026-12-14):
  - `CoinbaseFeed` (Coinbase Exchange's public WebSocket): subscribe, per-product heartbeats as "repeat" ticks, a 5 s silence watchdog, full-jitter backoff, sequence order, missed trades refetched over REST;
  - `PollingFeed` (CoinGecko `/simple/price` every 60 s for EVERY coin), merged with `CombinedFeed`; `coin_sources` from Coinbase's product list (26 of 32 coins, 27 after Render's rename), the rest polled;
  - `MarketState`: primary/fallback (CoinGecko takes over after 60 s, Coinbase takes back), the bad-tick filter with confirmation, re-sends every 15 s; `stale` on every quote (60 s, 180 s for polled);
  - `python -m app.worker` (arq): the catalogue from CoinGecko every 5 min (renames by id, nulls keep the last good value, a shared Redis token bucket, 429 + Retry-After), sources every 30 min; the leader rebuilds its feeds within 60 s of a change.

  231 tests (+ 3 opt-in live), mutation check 64/64. Measured live: trade → subscriber p50 225 ms / p99 887 ms, ingester 1.9 % of a core, 72 CoinGecko calls an hour. The live check found three bugs (fixed): a pretend price refusing the real one, a 10 s close wait on dead connections, quiet coins stuck on the fallback. See [PHASE_3_SUMMARY.md](PHASE_3_SUMMARY.md).
  - **Changed in Phase 3:** Coinbase *Exchange* (`ws-feed.exchange.coinbase.com`), not Advanced Trade: it has per-product sequences, trade ids and `last_trade_id` heartbeats. CoinGecko polls every coin, not only the unmapped ones (one call either way), so it's everyone's fallback. Sources are refreshed every 30 min, not with the catalogue. A `stale` field was added to quotes (the sketch had age only).
- **Phase 4 committed** (`38867b8`, 2026-12-15):
  - `GET /v1/ws` and `docs/STREAM_PROTOCOL.md` v1: `subscribe {coins | "all", throttleMs 1000/2000/5000}` (replaces, answered with a snapshot), `unsubscribe` (Paused), `ping`; `hello`, `snapshot`, `quotes`, `heartbeat`, `pong`, `error`, `closing {reason, retryMs}`; close codes per reason;
  - `QuoteHub` per API process: one Redis subscription, the whole market in memory (subscribe-then-snapshot), a synchronous join per phone, batch gaps repaired from the snapshot, Redis outages survived with phones connected, stale pushed by a deadline heap;
  - per phone: a receiver and a single sender, conflation by a set of changed coins, the phone's pace, heartbeats, a 10 s send limit (`slow_consumer`), ~1 h max age, size/rate limits, caps per process and per IP;
  - a drain on SIGTERM that sends every `closing` (random 1–10 s) BEFORE uvicorn's own shutdown.

  260 tests (+ 3 opt-in live), mutation check 20/20. Measured: 2,000 phones at 1 msg/s = 15 % of a core per 1,000 phones, 94 KB per phone (53 KB without compression), freshest quote at the phone p50 116 ms / p99 270 ms; 5,000 phones p99 336 ms. The storm measurement found that uvicorn closes WebSockets itself on shutdown (all 2,000 back within 1.2 s); with the drain first, reconnects spread over 10 s (busiest second 245). See [PHASE_4_SUMMARY.md](PHASE_4_SUMMARY.md).
  - **Changed in Phase 4:** `heartbeat` was added to the server's messages (the sketch had only WebSocket pings, which apps can't see). `auth` and `alert` stay for Phase 7. Compression is on (9× fewer bytes).
- **Phase 5 committed** (`ba2d520`, 2026-12-16):
  - one-minute candles from the prices the market accepted, built in the leader's memory, one merging upsert every 5 s (open/close by time, never a final minute); `candles_1m` in daily partitions (created ahead by the worker, checked by the leader, dropped after 14 days);
  - the worker: Coinbase's own minutes every 5 minutes replace ours and fill gaps (filled / corrected / confirmed); first-run history (Coinbase: 31 days of hours, every day since listing; CoinGecko for the rest), resumable, four coins at a time, one run at a time, a shared rate budget; roll-ups to hours and days every minute; sparklines from hours;
  - `GET /v1/market/coins/{id}/chart?range=LIVE|1D|7D|1M|1Y|ALL`: closed buckets only, ≤ 366 points, `nextUpdateAt`, cached in Redis until then, generations when the past changes, single flight, ETag / 304;
  - the 24 h change from our own minute 24 hours ago, for every source.

  302 tests (+ 3 opt-in live), mutation check 32/32. Measured: chart built from PostgreSQL p50 2–11 ms, from Redis 0.2–0.4 ms (a million candles); the 1D query opens 2 of 18 partitions; the leader's candle write 4 ms every 5 s. Live: the first run in 79 s (458 calls, Bitcoin's days back to 2015); our provisional minutes' close identical to the exchange's in 100 % of minutes. The live checks found and fixed: overlapping syncs, a 6× too slow first run, zero-volume minutes counted as gaps, a frozen price making February candles, a two-week-old ALL chart. See [PHASE_5_SUMMARY.md](PHASE_5_SUMMARY.md).
  - **Changed in Phase 5:** ranges are `LIVE / 1D / 7D / 1M / 1Y / ALL` with up to 366 points (1Y needs 365 days). Candles carry no `trades` count (Coinbase's REST candles don't have it). The 24 h change is ours, not the exchange's (Coinbase's covers 23–24 hours).
- **Phase 6A committed** (`2db6af1`, 2026-12-16) (Phase 6 split as planned: 6A first, because the ledger needs each day's FX rate):
  - the watchlist: `PUT` / `DELETE /me/watchlist/{coinId}` (idempotent), `POST …/{coinId}/move {afterCoinId}`, `POST …/import`; fractional keys (from RoamReady), new stars at the end (or `TOP`), one writer per person (row lock), every answer the whole list without keys;
  - settings: currency and appearance per account, no row until the first change, PATCH writes only the fields sent; the tick interval stays on the device;
  - FX: the ECB's reference rates via Frankfurter, fetched hourly by the worker (first run: everything since 2010 in one call), "the rate on or before a day", `GET /v1/fx[?date]` (public, ETag), `stale`.

  366 tests (+ 3 opt-in live), mutation check 29/29. Live: 12,648 rates in 1.9 s; watchlist and settings endpoints 1.9–3.1 ms; 40 concurrent drags from two phones all consistent; our EUR price 0.24 % from Coinbase's BTC-EUR (the old "€ on the dollar price": 7 %). The live check found `DISTINCT ON` sorting the whole rates table (GET /fx 12.6 ms → 2.0 ms with per-currency index probes). See [PHASE_6A_SUMMARY.md](PHASE_6A_SUMMARY.md).
  - **Changed in Phase 6A:** the watchlist API sends no positions (the array's order is the order); moves name the coin it follows, not an index. A new star's place is settled (end, or `TOP`). Appearance syncs, as planned (RoamReady kept it per device; the apps may keep a local override).
- **Phase 6B committed** (`1640ab2`, 2026-12-16):
  - the ledger: BUY / SELL / TRANSFER_IN with fee, currency and time; ids made on the phone (a retry answers 200, a used id 409); soft delete; keyset pages; the one-time import of the phone's holdings (each a BUY, default USD);
  - FIFO positions (`app/domain/ledger.py`, pure, Hypothesis): cost basis, realized / unrealized P/L, average cost; `409 INSUFFICIENT_BALANCE` at ANY moment (sales, edits, deletes), with a race test that fails without the per-person lock (`portfolios`: lock + cache version in one upsert);
  - currencies: each transaction keeps its day's rate (`usd_rate`, `rate_date`); costs at their own day's rate, values at today's; provisional rates made final by the worker's FX job;
  - `GET /me/portfolio?currency=` (default: settings) and `/history?range=1D|7D|1M|1Y|ALL` (one window-function query, cached with the ledger version + candle generations).

  422 tests (+ 3 opt-in live), mutation check 35/35 (six tests added for what it found). At the 10,000-transaction limit: report 49–56 ms, history 46–74 ms built / 4 ms cached, 172 serialized writes/s for one person. Live: two phones selling the same coin `[201, 409]`; the EUR value equal to public quotes × `/fx`. Found: a rate probe per transaction (72 ms → 6.7 ms by reading the rates once); Hypothesis caught the 28-digit trap in the test's own sums; a rollback expiring the user object. See [PHASE_6B_SUMMARY.md](PHASE_6B_SUMMARY.md).
  - **Changed in Phase 6B:** `TRANSFER_IN` has a price (what the coins were worth; 0 for an airdrop) and its fee counts as cost; the type and coin of a transaction can't be edited (delete and create); `deleted_at` is a soft delete with the id kept spent; percentages are JSON numbers, money text; history ranges are the charts' minus LIVE, default 1M.
- **Phase 7A committed** (`cc9c2f6`, 2026-12-16; Phase 7 split like Phase 6: 7A the alerts and in-app notifications, 7B devices, FCM push and the stream's `alert` message):
  - `price_alerts` (PRICE_ABOVE / PRICE_BELOW in the alert's own currency, CHANGE_UP / CHANGE_DOWN on the 24 h change; one-time or repeating; ACTIVE / PAUSED / TRIGGERED; `armed`; `version`) and `notifications`; `GET|POST /me/alerts`, `GET|PATCH|DELETE /me/alerts/{id}`, `GET /me/notifications` (+ read, read-all); ids made on the phone;
  - the alert engine in the leading ingester: an in-memory book, sorted per coin and currency (`app/domain/alert_book.py`, Hypothesis against brute force); every new price is checked (held fat fingers never are); a flush every 250 ms fires a moment's alerts in ONE statement that also writes the notifications, only `WHERE version = <seen> AND status = 'ACTIVE' AND armed`;
  - re-arming with a margin (0.5 % / 1 point); never from stale or seed prices; changes from the API by polling every second; the full reload in pages of 5,000.

  468 tests (+ 3 opt-in live), mutation check 38/38 (three tests added for what it found). 100,000 alerts: 3.5 µs per price (looping over one coin's alerts: 150 µs); firing 2,000 in one statement 47 ms; price → notification committed p50 177 ms. Live: alerts already met fired within ~1 s of the POST; 9 real crossings, the exchange's time → committed p50 293 ms; every one-time alert exactly once. Found: `model_dump()` turned PATCH prices into text (every unchanged PATCH was a change; 6B's PATCH fixed too); the full reload held the leader's one connection for 370 ms (pages); a partial index in the wrong order and a stale estimate (pages and re-arming). See [PHASE_7A_SUMMARY.md](PHASE_7A_SUMMARY.md).
  - **Changed in Phase 7A:** the kinds are four (`CHANGE_24H ±N` became `CHANGE_UP` / `CHANGE_DOWN` with a positive percent); price alerts have a currency; `alert_events` merged into `notifications` (each firing is one notification); the ingester polls the database for changes instead of a Redis message; an alert made while its condition holds fires at once.
- **Phase 7B built** (2026-12-16), waiting for review:
  - `devices` (one per app installation, its FCM token; `GET|PUT|DELETE /me/devices/{installationId}`); login with `X-Installation-ID` takes an installation over (older sessions revoked, someone else's device row deleted); logout deletes the device; stale devices go after 60 days;
  - the notification row is the push outbox (`push_state`, attempts, `push_next_at`), written PENDING by the firing statement; after each flush the ingester publishes on `ct:alerts:fired` and queues `push_alerts_job`;
  - the worker: claim with a 60 s lease, one push per device (a summary for several), record every outcome in one statement `WHERE push_state = 'SENDING'`, backoff ≤ 60 s, 5 attempts, expiry after 10 minutes, dead tokens forgotten; a sweeper every 5 s (`SKIP LOCKED`) for anything the job missed;
  - the stream's `auth` / `authed` / `alert` / `auth_expired` (alerts only to their owner's sockets, never conflated).

  512 tests (+ 3 opt-in live), mutation check 34/34 (five tests added and two strengthened for what it found). The idle sweep next to 1,000,000 notifications 0.5 ms (270 ms without the partial index); delivering 2,000 notifications 29 ms of our own work; price → FCM called p50 214 ms (362 ms with arq's default poll). Live: the exchange's time → on the stream p50 287 ms, → pushed p50 355 ms; three alerts at once = one summary push; logout → SKIPPED. Real FCM (project `cryptotracker-2dec6`): the key works; Google's round trip p50 213 ms warm, ~1.1 s cold, so the worker warms FCM up at start (first alert 1.1 s → 0.53 s after the stream). A real phone is checked in the apps' 7B. See [PHASE_7B_SUMMARY.md](PHASE_7B_SUMMARY.md).
  - **Changed in Phase 7B:** the outbox is the notification row itself, not a separate table; old notifications were marked SKIPPED by the migration; the stream's `auth` is optional and can be sent any time (also `null` to sign out).
- **Phase 7B committed** (`479ff06`, 2026-12-16).
- **Phase 8 split** (like 6 and 7):
  - **8A committed** (`554e38a`, 2026-12-16): one image, Docker Compose (db 5456, redis, api ×2, ingester ×2, worker, nginx 8096 with the WebSocket upgrade, Jaeger 16696, Prometheus 9096); metrics read at scrape time from the counters each process already keeps, plus histograms (feed lag per source, a batch's age at each API, one send, FCM, jobs, REST by route template) and 14 alert rules; OpenTelemetry tracing (from FlagKit), with the trace carried from the ingester's `alerts.fire` through the push job to `fcm.send`; chaos under 4,000 sockets inside the Compose network.

    553 tests (+ 3 opt-in live), mutation check 32/32 (one skipped: an ambiguous pattern). Chaos (SIGKILL from the VM): the leader → the standby led within the same second; Redis → hubs resynced in 0.7 s, phones saw nothing; an API replica → 2,002 dropped sockets back within 5 s; the leader's internet cut for 60 s → stale at the limit, fresh 6 s after; rolling restarts → 0 failed connects, replicas left at 2,002 / 1,998. Run 2's verdict: 4,000 of 4,000 up to date at the end. One replica with 4,000 sockets: 0.35 cores, 530 MB; a batch reaches the hubs p50 197 ms after the trade. See [PHASE_8A_SUMMARY.md](PHASE_8A_SUMMARY.md).
  - **Changed in Phase 8A:** the stream has its own nginx upstream (`max_fails=0`, `least_conn`): with the passive check, a rolling restart shut both replicas out (a WebSocket probe never finishes). Services on both networks are reached by internal-only names (`db.internal`): cutting the ingester's internet had cut its database. Feed-lag alerting is split: a polled price is ~30 s old by nature. `ct_feed_events_total` added after the Mac's own internet flapped mid-session. Restart policies added (there were none).
  - **8B committed** (`67670f8`, 2026-12-16): Schemathesis on every REST operation (`scripts/fuzz_api.py`: a single pass with ids pinned, a stateful pass through the schema's links, a reviewed baseline of 11 business rules); a model-based fuzz of the stream protocol in the suite (`tests/test_stream_fuzz.py`); the open-loop load test (`scripts/load_final.py`) under 4,000 phones; GC tuning (`app/core/gc_tuning.py`, on in Compose) with `ct_gc_pause_seconds` and a 15th alert rule.

    588 tests (+ 3 opt-in live), mutation check 24/26 (2 equivalent; two tests strengthened for what it found). REST fuzz: 4,636 requests against the baseline, 0 failures; 2,630 with NUL, no 500. Stream fuzz: 2,000 conversations and 500 churn rounds, no bug. GC: full collections stopped each replica ~200 ms every ~12 s; frozen heap + young generation 20,000 → p99 at 200/s 1,460 → 59 ms, no full collections, CPU −22%. Capacity ≈ 400 req/s with 4,000 phones on two replicas (one core each); past ~450/s the laptop's VM is the limit. See [PHASE_8B_SUMMARY.md](PHASE_8B_SUMMARY.md).
  - **Changed in Phase 8B:** request rules made strict (instants are ISO text with a zone, days `YYYY-MM-DD`, switches `true`/`false`, percent 0.01–1000), documented in API_CONTRACT's "Rules for every request". Not done (stays a future idea): a leader whose feeds are all dead steps down.

**The apps** (on `feature/api-binding` in each app's repo):

- **Android 7A committed** (`98ee765`, 2026-12-16): Retrofit behind `MarketApiService`, real charts and FX, "Sign in to sync", the watchlist, ledger and settings synced (Room as the offline source of truth, a merge at the first sign-in), holdings migrated to transactions (Room 2 → 3) with Buy / Sell / Transfer in. FIFO agrees with this repo's on 312 exported ledgers (`scripts/export_ledger_vectors.py`).
  - **Changed in Android 7A:** quotes are **polled** from `/v1/market/quotes` instead of a simulated walk on real prices (only real prices are shown; 7B swaps in the stream). `POST /v1/me/portfolio/import` is not used: a guest's ledger can hold sales, so each transaction is uploaded with its own id through the idempotent create.
- **Android 7B committed** (`9133711`, 2026-12-19): the stream behind the same `StateFlow` (`throttleMs` = the interval, Paused unsubscribes, background disconnects, `retryMs` / jittered backoff / heartbeat silence, the poll as fallback), a Live / Reconnecting / Delayed chip, price alerts and notifications, FCM push via `PUT /v1/me/devices`. Live check passed for the stream (socket counted by `ct_stream_connections`, reconnect across a restart of both replicas); real FCM pushes checked on the emulator signed in as demo (background notification, tap → Coin Detail warm and after process death, foreground deduped against the stream; a reinstall's dead token came back NotRegistered and the device token was cleared).
- **iOS 7A committed** (`b6097e1`, 2026-12-19): `URLSession` behind the existing `MarketService` and the `CurrentValueSubject` (quotes polled, as on Android), tokens in the Keychain, the server URL from `Config/Local.xcconfig` (untracked), SwiftData as the offline source of truth with sync states, holdings moved to `BUY` transactions with their own UUIDs, drags sent as `move {afterCoinId}`. FIFO checked against the same 312 exported ledgers: 309 match to the 18th decimal; 3 random ones with billions of money differ by 1e-18 because Swift's `Decimal` keeps 38 digits (pinned in the test). 339 tests in 51 suites; the mutation check caught all 12 deliberate bugs. Checked live on the simulator against Compose: the upgrade from the old app (holdings → `BUY`, stars kept), prices and euro/pound conversion, chart ranges, the first-sign-in merge into the demo account, a sale and a drag/unwatch reaching the server within a second, and changes made on the server arriving on *Sync now*. Two engine bugs found by the new tests and fixed (a sync asked for in the instant one finished was lost; ".." in refusal messages); sign-out now asks first, as on Android.
- **iOS 7B committed** (`500bc37`, 2026-12-19): the stream behind the same `CurrentValueSubject` with `URLSessionWebSocketTask` (subscribe with the Settings interval as `throttleMs`, Paused stays connected but unsubscribed so alerts still arrive, the background disconnects, `retryMs` / jittered backoff / 2 × heartbeat silence, `auth` only on a change, the poll only while the stream can't deliver), a Live / Reconnecting / Delayed / Paused chip, price alerts (online only, phone-made UUIDs) and notifications, a bell, an in-app banner, and push handling (tap → Coin Detail or the list, warm and cold; a push the stream already showed isn't shown again). No APNs without a paid Apple developer account: the device is registered with `pushToken: null` and pushes are tested with `xcrun simctl push`; a `PushTokenSource` is where Firebase plugs in. 422 tests in 61 suites; the mutation check caught all 14 deliberate bugs. Checked live against Compose: `ct_stream_connections` 1 and no quote polls while Live, Paused / background / both API replicas stopped (3 fallback polls, then the socket back), alerts fired within a second and counted on the bell, the banner's *View* opening the coin and marking it read. One bug found live and fixed (the delete confirmation lowercased the currency).
- CryptoTracker is complete on both apps.

---

## Why CryptoTracker, and What It Teaches

This is the 10th backend. The focus is still **backend expertise**.

| Project | What it taught |
| --- | --- |
| SpendWise (sync) | Auth and refresh tokens; data owned by one user; money; SQL aggregation; a scheduler; production basics |
| Evently (async) | The event loop; races on shared rows; idempotency keys; outbox + worker; rate limits; SSE + LISTEN/NOTIFY |
| Momentum (async) | Offline two-way sync; calendars; analytics at scale; Redis, arq; ETag/If-Match; Docker; Prometheus |
| ConnectHub (async) | Per-viewer data; feeds (fan-out); hot counters; FCM push; Socket.IO chat; media uploads; moderation |
| DevJourney (async) | A CMS with versioned releases; catalog deltas; a learning graph; search ranking; tracing; partitioning |
| RoamReady (async) | PostGIS; shared trips with roles; fractional ordering; route algorithms; offline packs; a resilient third-party client |
| TrackLite (async) | A write-heavy ingestion API; exactly-once from retries; partitions; rollups; funnels; data governance |
| FlagKit (async) | A read-heavy control plane; snapshots and 304s; SSE propagation in milliseconds; outbox; a spec shared by three languages |
| **CryptoTracker** (async) | **A real-time market data pipeline: one noisy upstream in, thousands of phones out, every price fresh, every number exact** |

Every earlier stream was *rare events* (a flag changed, a seat was sold). Here the data never stops: Bitcoin alone trades many times a second. What is new:

1. **Consuming someone else's real-time feed.** The server keeps ONE WebSocket connection to an exchange for all users (not one per phone). It must survive disconnects, silence (connection open but no data), gaps, bad ticks and coin renames (MATIC → POL, RNDR → RENDER are in the seed today), and say honestly when a price is stale.
2. **A single writer with a hot standby.** Exactly one **ingester** process owns the market (like the apps' `PriceTicker` singleton). A second one waits; a PostgreSQL advisory lock decides who leads, and we measure how long prices stop when the leader is killed.
3. **Fan-out with conflation and backpressure.** One upstream tick must reach thousands of sockets. A phone on a slow network must never slow the others. "Latest value wins" (exactly what `StateFlow` and `CurrentValueSubject` do in the apps) is now done on the server, per connection, at the speed each phone asked for.
4. **A real WebSocket protocol, both directions.** SSE (Evently, FlagKit) only talks one way. Here the phone says *which* coins it is looking at and *how often* it wants updates (the apps' 1 s / 2 s / 5 s / Paused setting), so the server sends only that. Sequence numbers, snapshots on subscribe, heartbeats, graceful drain.
5. **Time series.** Ticks become 1-minute OHLC candles, rolled up to hours and days, kept in partitions with retention, with gaps found and backfilled from the exchange. Charts for 1D / 7D / 1M / 1Y read the right resolution in milliseconds.
6. **Money that is exact.** `NUMERIC` in the database, `Decimal` in Python, decimal **strings** on the wire (what Coinbase and Kraken do; the iOS app already does). A portfolio becomes a **transaction ledger** with FIFO cost basis and realized / unrealized profit.
7. **Real currencies.** Both apps say "prices are reformatted, never re-rated" (EUR shows the USD number with a € sign). Daily FX rates fix that, and every transaction remembers its own currency, which fixes the "buy price has no currency" gap both apps document.
8. **Price alerts that fire once.** "Tell me when BTC goes above $70,000": checked on every tick for every user, cheaply (a sorted index, not a loop over all alerts), fired exactly once even when the price jumps over the line between two ticks, and delivered by FCM push when the app is closed.

---

## What the Apps Have Today (from their code, 2026-12-13)

Both apps are finished at **Phase 6**, clean on `main` and in sync with `origin`. They were built as reactive-streams showcases with a **simulated market**: no backend, no network. The design is already ready for one: both say "a real WebSocket behind the same interface; the pipelines should not change shape at all" in their roadmaps.

| | Android | iOS |
| --- | --- | --- |
| Market source | `FakeMarketApiService` reads `assets/coins_seed.json` (600 ms delay) | `FakeMarketService` reads `coins_seed.json` |
| Live prices | `PriceTicker`: `StateFlow<Map<CoinId, Quote>>`, random walk pulled back to the seed price, per-coin volatility from the seed's 7-day sparkline | `PriceTicker`: `CurrentValueSubject`, same model |
| Catalogue | 32 coins (BTC … VET), CoinGecko `/coins/markets` shape, snake_case | Same 32 coins and values |
| Money | `Double` (rounded with `BigDecimal` only at display) | `Decimal`, money as **strings** in the JSON |
| Watchlist | Room `watch_items(coin_id PK, added_at)`, newest first, no reorder | SwiftData `WatchItem(coinID unique, addedAt, sortIndex)`, **drag to reorder** |
| Portfolio | Room `holdings(id Long autoincrement, coin_id, amount, buy_price, created_at)`; no sell, no currency | SwiftData `HoldingRecord(id UUID, …)`; no sell, no currency |
| Coin detail chart | `Live` (ticks since the screen opened, 60 max) and `7D` (seed sparkline) | Same: `live` and `week` |
| Settings | Currency USD / EUR / GBP / JPY (format only), tick interval 1 s / 2 s / 5 s / Paused, appearance (DataStore) | Same three (UserDefaults); interval names fast / standard / relaxed / paused |
| Accounts | None | None |
| Tests | 353 JVM + 97 instrumented | 239 in 37 suites |

Differences the backend has to settle once for both: money type (Double vs Decimal), holding ids (Long vs UUID), watchlist order (newest first vs user order).

---

## Technical Decisions

- **The server owns the market.** Apps never talk to an exchange. One upstream connection serves every user, the API keys (if any) stay on the server, and alerts can fire while every phone is asleep.
- **Three kinds of process**, each with one job:
  - `api` (many copies): REST + the apps' WebSockets. Holds no market state of its own.
  - `ingester` (one active + one standby): reads the exchange, keeps the latest quote per coin, builds candles, runs the alert engine. Leader chosen by a PostgreSQL advisory lock.
  - `worker` (arq): catalogue refresh, FX rates, candle rollups, retention, backfill, push delivery.
- **Redis between them:** a hash with the latest quote per coin (the snapshot), one pub/sub channel for quote batches, a cache for charts. Losing a tick message is fine (the next one replaces it, and every subscribe starts with a snapshot). Losing an **alert** is not, so alerts go through an **outbox** (FlagKit's pattern).
- **The feed is an interface** (`MarketFeed`). Three implementations:
  - `SimulatedFeed`: the apps' random walk ported to Python, with a seeded random generator. Default for tests and offline development, and a demo mode.
  - `CoinbaseFeed`: live prices from Coinbase's public WebSocket ticker channel (no account needed; to confirm in Phase 3).
  - `PollingFeed`: for coins with no live product on the exchange, prices polled every ~60 s from CoinGecko, marked with their source and age.
- **Catalogue data** (rank, market cap, volume, supply, all-time high) from CoinGecko's `/coins/markets` every 5 minutes: the exact payload the apps' DTOs were modelled on. The free "demo" key goes in `.env` (you create it; it never goes in git).
- **Coin ids never change** (`bitcoin`, `matic-network`); symbol and name can. The apps' stored stars and holdings keep working through a rename.
- **Money:** `NUMERIC` columns, `Decimal` in Python, decimal strings on the wire (`"67240.50"`), percentages as JSON numbers. Rounding happens only for display, on the phone.
- **Public market, private data.** Market endpoints and the price stream need no login (cacheable, the app works on first launch). Watchlist, portfolio, alerts and settings need an account (JWT + refresh, as before). At first sign-in the phone uploads its local stars and holdings once (idempotent), so nobody loses data by signing in.
- **The client stream is a plain WebSocket** (`/v1/ws`) with a small written protocol (`docs/STREAM_PROTOCOL.md`), not Socket.IO. Both apps' HTTP clients have WebSocket support built in (OkHttp, `URLSessionWebSocketTask`).
- **Times:** ISO-8601 UTC with milliseconds on the wire, as in every earlier project. Candles are keyed by the **exchange's** trade time, not the time we received it.

---

## Data Model (first sketch)

- `users`, `refresh_tokens`, `devices` (FCM tokens) (ported)
- `coins` (id, symbol, name, rank, market_cap, volume_24h, circulating_supply, total_supply?, ath, updated_at, active)
- `coin_sources` (coin_id, venue `coinbase` / `coingecko` / `simulated`, product id `BTC-USD`, priority, enabled)
- `quotes_latest` (coin_id, price, change_24h_pct, source, exchange_time, received_at, seq): the durable copy of the Redis snapshot, written every few seconds
- `candles_1m` partitioned by day; `candles_1h`; `candles_1d` (coin_id, bucket_start, open, high, low, close, volume, trades)
- `fx_rates` (date, base `USD`, quote `EUR`, rate)
- `watchlist_items` (user_id, coin_id, position text (fractional order), added_at)
- `portfolio_transactions` (id UUID from the phone, user_id, coin_id, type BUY / SELL / TRANSFER_IN, amount, price, fee, currency, usd_rate, executed_at, note, deleted_at)
- `user_settings` (currency, appearance)
- `price_alerts` (id, user_id, coin_id, kind PRICE_ABOVE / PRICE_BELOW / CHANGE_24H, threshold, repeat, status ACTIVE / TRIGGERED / PAUSED, last_triggered_at)
- `alert_events`, `notifications`, `outbox`

---

## API (first sketch)

**Market (public, cacheable):** `GET /v1/market/coins` (catalogue + latest quote, ETag) · `GET /v1/market/coins/{id}` · `GET /v1/market/quotes` (snapshot + `seq`) · `GET /v1/market/coins/{id}/chart?range=LIVE|1D|7D|1M|1Y|ALL` · `GET /v1/fx`

**Stream:** `GET /v1/ws` (WebSocket). Phone → server: `subscribe {coins, throttleMs}`, `unsubscribe`, `auth {token}` (optional, for alert messages), `ping`. Server → phone: `hello`, `snapshot {seq, quotes}`, `quotes {seq, quotes}`, `alert`, `pong`, `error {code}`, `closing {reason, retryMs}`.

**Auth:** `POST /auth/register|login|refresh|logout` · `GET /me` · `POST|DELETE /me/devices`

**Watchlist:** `GET /me/watchlist` · `PUT /me/watchlist/{coinId}` (star, idempotent) · `DELETE /me/watchlist/{coinId}` · `POST /me/watchlist/{coinId}/move` · `POST /me/watchlist/import`

**Portfolio:** `GET|POST /me/portfolio/transactions` · `PATCH|DELETE /me/portfolio/transactions/{id}` · `GET /me/portfolio` (positions, totals, P/L, in a currency) · `GET /me/portfolio/history?range=` · `POST /me/portfolio/import`

**Alerts:** `GET|POST /me/alerts` · `PATCH|DELETE /me/alerts/{id}` · `GET /me/notifications`

**Settings:** `GET|PATCH /me/settings`

---

## Phases

Each phase ends with tests, `docs/PHASE_N_SUMMARY.md`, README / LEARNING_NOTES / ROADMAP updates, real measurements where the phase is about speed, and a **review stop**. Nothing is committed before your review.

### Backend

1. **Foundation, accounts and the coin catalogue.**
   - Project setup, config, structured logging, the error format, plain-ASGI middleware, auth with refresh tokens (ported from FlagKit).
   - The money rules in code: `NUMERIC`, `Decimal`, a `DecimalString` schema type that refuses floats and `NaN`, written once and used everywhere.
   - `coins` seeded from the apps' own `coins_seed.json` (same 32 ids, so the apps' stored stars and holdings still match).
   - `GET /v1/market/coins` and `/coins/{id}` with seed prices, content ETag and 304, no login needed.
   - `docs/API_CONTRACT.md` plus JSON fixtures that the app phases will decode in their own tests.
2. **The market engine (ingester) with a simulated market.**
   - The `MarketFeed` interface and `SimulatedFeed`: the apps' walk (per-coin volatility, pull back to the anchor, 24 h baseline) ported to Python, reproducible with a seed.
   - `python -m app.ingester`: leader election with a PostgreSQL advisory lock; the standby takes over when the leader dies.
   - Market state in memory (latest quote + sequence number per coin); conflated batches published every 250 ms with only the coins that moved.
   - Redis snapshot hash + pub/sub; `quotes_latest` written every few seconds; `GET /v1/market/quotes`; feed health in `/ready`.
   - Measured: failover gap after `kill -9`, CPU per 1,000 ticks/s.
3. **Real market data.**
   - `CoinbaseFeed`: subscribe, heartbeats, reconnect with jittered backoff, a watchdog for a silent connection, resubscribe, gap detection, exchange time vs received time.
   - `coin_sources` mapping built from the exchange's product list; coins without a live product fall back to `PollingFeed`; every quote says its `source` and age, and goes `stale` after 60 s.
   - Catalogue refresher (worker, every 5 min) from CoinGecko with a token bucket for the free tier, `429` + `Retry-After` handled, the last good data kept; renames handled without changing ids.
   - A bad-tick filter (a jump far outside the coin's normal move must be confirmed by the next tick).
   - Tests never touch the internet: recorded exchange messages replayed, and a fake exchange WebSocket server that disconnects, goes silent and skips sequence numbers. One opt-in live test.
4. **The live stream to the apps (WebSocket).**
   - `/v1/ws` and `docs/STREAM_PROTOCOL.md` v1: subscribe to the coins on screen (or `all`) at a `throttleMs` of 1,000 / 2,000 / 5,000 (the apps' setting); Paused = unsubscribe.
   - One Redis subscription per process (a `QuoteHub`, like FlagKit's `RevisionHub`); a latest-value buffer per connection, sent at that connection's pace.
   - Snapshot on subscribe (subscribe first, then read, so nothing is missed), sequence numbers so a phone can spot a gap and ask again.
   - Backpressure: a slow phone gets conflated, then closed with `slow_consumer`; it never delays anyone else. Heartbeats, size limits, connection caps per process and per IP.
   - Graceful drain on deploy (`closing` + random retry), reconnect storms measured.
   - Measured: 2,000 sockets; exchange tick → phone latency p50 / p99; memory per socket; CPU per 1,000 sockets.
5. **Candles and charts.**
   - The ingester builds 1-minute OHLCV candles from ticks (late ticks still update their minute: upsert with `LEAST` / `GREATEST`).
   - `candles_1m` in daily partitions (TrackLite's way), rolled up to hours and days by the worker; retention drops old minute partitions.
   - Gap detection and backfill from the exchange's REST candles (rate-limited), including a first-run backfill of history.
   - `GET /v1/market/coins/{id}/chart?range=…`: the right resolution for the range, at most ~300 points, cached in Redis until the next candle closes. `LIVE` returns the last hour of minutes so the app's live chart starts full instead of empty.
   - The 24 h change from the candle 24 hours ago and the 7-day sparkline from hourly candles (both replace seed values).
6. **Your data: watchlist, portfolio ledger, real currencies.**
   - Watchlist: star / unstar (idempotent), user order with fractional positions (RoamReady's way), one-time import of the phone's local stars.
   - Portfolio as a transaction ledger: BUY / SELL / TRANSFER_IN with fee, currency and time; ids made on the phone (UUID), so a retried create never duplicates.
   - Positions on the server: FIFO lots, realized P/L on sells, unrealized P/L from the live price, average cost. Selling more than you hold → `409 INSUFFICIENT_BALANCE`, with a race test that fails without its lock.
   - FX rates (USD → EUR / GBP / JPY) fetched daily by the worker from a free ECB-based source; every transaction stores the USD rate of its day; `GET /me/portfolio?currency=EUR` converts properly.
   - Portfolio value history (`/history?range=`) from positions over time × candles: the heaviest SQL of the project, cached.
   - Settings sync (currency, appearance). The tick interval stays per device.
   - (If this phase is too big at review time, it splits into 6A watchlist + settings + FX and 6B the ledger.)
7. **Price alerts and push notifications.**
   - Alerts: above / below a price, or a 24 h move of ±N %; one-shot or re-arming (with hysteresis so a price wobbling on the line doesn't spam); a limit per user.
   - The alert engine inside the ingester: per coin, thresholds kept sorted; a move from p0 to p1 finds every crossed threshold with a binary search, even when the price jumps over one between ticks. Index updated through Redis when alerts change.
   - Fires exactly once: a conditional `UPDATE … WHERE status = 'ACTIVE' RETURNING` + an outbox row in the same transaction → worker → FCM push + an in-app notification. Device token lifecycle as in ConnectHub.
   - No alert storm after an outage: crossings are not fired from stale prices; the first fresh price is checked once.
   - The `alert` message on the WebSocket when the app is open (after `auth`).
   - Measured: 100,000 alerts in memory, the cost per tick; trigger → push sent p50.
8. **Production.**
   - Docker Compose: db 5456, redis, api ×2, ingester ×2 (leader + standby), worker, nginx 8096 (WebSocket upgrade), Jaeger 16696, Prometheus 9096. (8A)
   - Chaos: `kill -9` the leading ingester, restart Redis, silence the exchange, rolling-restart the API under 4,000 sockets; every socket back and up to date.
   - Metrics that matter for a market: feed lag (exchange time → published), fan-out lag, conflated / dropped counts, slow consumers, candle gaps; OTEL tracing (from FlagKit).
   - Schemathesis fuzzing of the REST API, a WebSocket fuzz of the protocol, final load test, docs.

### Android integration (CryptoTracker Android, branch `feature/api-binding`)

The repo's roadmap ends at Phase 6, so the integration is **7A / 7B** (as in TrackLite and FlagKit). The app's design and its pipelines stay; only what feeds them changes.

- **7A: the real backend over REST, and accounts.**
  - Retrofit + OkHttp behind the existing `MarketApiService` (it was shaped as a Retrofit service on purpose); the fake moves to tests.
  - Catalogue and prices from the server; coin detail gets real ranges (Live, 1D, 7D, 1M, 1Y) from the chart endpoint.
  - "Sign in to sync" in Settings (the market works without it); watchlist and portfolio backed by the server with Room as the offline cache; the one-time import at first sign-in.
  - Holdings become transactions: Room migration 2 → 3 (UUID ids, currency, type), a **Sell** action in the holding editor.
  - Real currency conversion with FX rates; decimal strings parsed with `BigDecimal` at the mapper.
  - The simulated ticker stays for one more phase, now seeded from the server's snapshot.
- **7B: live prices and alerts.**
  - An OkHttp WebSocket stream behind the same `quotes: StateFlow<Map<CoinId, Quote>>`: the roadmap's own exercise ("if the pipelines change shape, the abstraction was wrong").
  - Foreground only (`ProcessLifecycleOwner`); the tick interval setting becomes `throttleMs`; Paused unsubscribes; reconnect with backoff and jitter; a gap → new snapshot; a small "Live / Reconnecting / Delayed" indicator.
  - Price alerts screen (create, list, pause, delete), FCM push, tapping a notification opens Coin Detail.

### iOS integration (CryptoTracker iOS, branch `feature/api-binding`)

Also **7A / 7B**, the same scope (Android is the spec). The differences: `URLSession` and `URLSessionWebSocketTask` behind the existing `MarketService` and the `CurrentValueSubject`; tokens in the Keychain; the server URL from an untracked `.xcconfig`; the drag-to-reorder watchlist maps straight onto the server's positions; `Decimal` money needs no change. Push on the simulator is checked as far as the simulator allows.

---

## Decisions for the Plan Review

1. **CryptoTracker next, with the 8 backend phases above** (recommended), then Android 7A/7B, then iOS 7A/7B. Your reading of the list is right: the 12th app is a ConnectHub variant (same backend), NoteMind waits for the AI track, WeatherNow and PhotoGallery are small, and ModularHub / the starter kits get no backend.
2. **The server owns the market** (recommended): one upstream connection, one ingester, fan-out to the phones. The alternative (each phone connects to an exchange itself) needs no backend, so it teaches nothing here and alerts couldn't fire while the app is closed.
3. **Coinbase's public WebSocket for live prices + CoinGecko for the catalogue, with the simulated market kept** for tests, offline work and demos (recommended). Binance or Kraken would fit the same `MarketFeed` interface if you prefer one of them.
4. **A plain WebSocket with our own small protocol** (recommended), because the phone has to send subscriptions and its speed. SSE (one direction) and Socket.IO (already done in ConnectHub) are the alternatives.
5. **Market public, account only for sync**, with a one-time import of the phone's local stars and holdings at first sign-in (recommended). The simpler alternative is a login screen at launch, as in the earlier apps.
6. **Portfolio as a transaction ledger with Sell and FIFO profit** (recommended). The alternative keeps today's holdings as they are (buy lots only, no realized profit).
7. **Real currency conversion with daily FX rates** (recommended), instead of keeping "formatted, never converted".
8. **Plain PostgreSQL partitions for candles** (recommended), as in TrackLite. TimescaleDB would do rollups for us, but it is an extension Postgres.app doesn't ship, and doing it by hand is the lesson.
9. **Money as decimal strings on the wire** (recommended). iOS already reads them; Android parses them with `BigDecimal` at the mapper and keeps `Double` only for drawing charts.
