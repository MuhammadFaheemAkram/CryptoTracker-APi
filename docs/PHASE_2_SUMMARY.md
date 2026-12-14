# Phase 2 Summary: The Market Engine (Ingester) with a Simulated Market

## 🎯 Phase Goal

Make the market move, on the server, with exactly one writer:
- the `MarketFeed` interface, and the apps' random walk ported behind it (`SimulatedFeed`);
- a separate **ingester** process: one leader chosen by a PostgreSQL advisory lock, a hot standby that takes over in milliseconds;
- the live market in **Redis** (a snapshot + a channel of batches), written atomically, with a **fencing token** so a replaced leader can't write;
- the API serving live prices from that snapshot, with PostgreSQL as the fallback, each document built once per batch;
- measured: the cost per 1,000 ticks/s, and the market's silence when the leader is killed.

## 🧱 What Was Implemented

**The feed (`app/market/ticks.py`, `simulated_feed.py`):**
- `Tick(coin_id, price, exchange_time, source, open_24h)` and the `MarketFeed` protocol (`name`, `ticks()`): the interface Phase 3's Coinbase feed will implement.
- `SimulatedFeed`: Android's `PriceTicker` ported number for number. Per-coin volatility from the coin's own 7-day sparkline (clamped 0.04 %–0.6 %), a 4 % pull back to the anchor (the seed price), the 24 h change from a fixed baseline. Prices rounded to 7 significant digits as exact `Decimal`s, minimum 1e-8. A seeded `random.Random` makes it reproducible. Steps run on a fixed schedule (start + n × step), skipping ahead instead of bursting when late.

**The leader's memory (`app/market/state.py`):**
- `MarketState`: the latest `LiveQuote` per coin. Ticks for unknown coins, prices ≤ 0 and older times are ignored and counted. An unchanged price moves the times but sends nothing.
- **Conflation:** a coin that moved is only *marked*; a batch sends each marked coin's current quote once. There are two separate sets of marks, for Redis (every 250 ms) and PostgreSQL (every 5 s). A failed write puts its marks back.

**Redis (`app/market/snapshot.py`, `app/core/redis_client.py`):**
- Keys: `ct:market:quotes` (hash), `ct:market:seq`, `ct:market:term`, `ct:market:heartbeat`; channel `ct:market:batches`. Values are already the wire's camelCase JSON, with money as text.
- **One Lua script per write:** fencing check (a lower term → refused, `FencedError`), heartbeat, `INCR` the seq (never below the leader's floor), `HSET` the moved coins, `PUBLISH {"seq", "quotes"}`. It also reports when the hash didn't exist before, so the leader resends the whole market.
- **One Lua script per read:** the seq and the whole hash together.
- Redis database 1 for dev, 3 for tests. `redis==5.3.1` (below 6, for Phase 3's arq).

**The ingester (`app/ingester/`, `python -m app.ingester`):**
- `leader.py`: `LeaderLock`, a dedicated connection (NullPool, AUTOCOMMIT, TCP keepalives, `application_name=cryptotracker-ingester`):
  - The standby **blocks in `pg_advisory_lock`** in `lock_timeout` slices (5 s) and is woken by PostgreSQL the moment the lock frees.
  - Each new leader takes `nextval('ingester_term_seq')` as its term.
  - The watchdog checks `pg_locks` (the lock itself, not just the connection) every second.
  - Every use of the connection is serialized. Any SQLAlchemy error on it counts as `LeadershipLost`.
- `engine.py`: `MarketEngine`.
  - `start()`: reads the catalogue and `quotes_latest`, then Redis's snapshot when its seq is at least as high. It marks every coin for both writers.
  - `run()`: four tasks: consume the feed; publish every 250 ms (heartbeat only when nothing moved); save every 5 s; watch the lock.
  - Graceful stop: the feed is cancelled, the loops finish their current write, then one final publish and save.
  - Redis down: keeps leading and saving to PostgreSQL, warns once per outage.
- `quote_store.py`: the leader's reads, and one multi-row upsert that **never goes back in time** (`WHERE quotes_latest.quoted_at <= excluded.quoted_at`). It runs on the lock's own connection.
- `__main__.py`: standby → leader → standby…; SIGTERM/SIGINT stop it gracefully.
- Migration `1ad324b29bc2`: `quotes_latest.received_at`, `quotes_latest.seq`, `CREATE SEQUENCE ingester_term_seq` (by hand: autogenerate doesn't see standalone sequences).

**The API (`app/services/market_view.py`):**
- `MarketView` (one per process):
  - It reloads the catalogue from PostgreSQL at most every `catalogue_cache_seconds` (10 s), with a lock so only one request reloads it.
  - Every request does one Redis `GET ct:market:seq`; the full snapshot is read only when the seq changed.
  - The list and quotes documents are built once per (catalogue version, seq), as ready bytes, their **gzip** (compressed once, `mtime=0`) and an ETag.
- A coin's quote comes from the snapshot when it's there, else from `quotes_latest`. With Redis down, everything is served from PostgreSQL, and Redis isn't asked again for 2 s.
- **gzip, negotiated** (Phase 1 promised it with the prepared snapshot):
  - A phone that sends `Accept-Encoding: gzip` (OkHttp and URLSession do on their own) gets the gzip bytes and ETag `"mk-…-gzip"`.
  - Either ETag gets a 304, and every answer carries `Vary: Accept-Encoding`.
  - `accepts_gzip()` was ported from FlagKit and respects `gzip;q=0`.
- **New:** `GET /v1/market/quotes` → `{currency, seq, quotes: [{coinId, price, change24hPct, source, updatedAt}]}`, listed coins by rank, `Cache-Control: public, max-age=1`, ETag `"mq-…"`.
- `/health` adds `redis`. `/ready` adds `redis` and `market` (`live` / `stale` / `unknown`), and neither can make it 503.

**Contract:** `market_quotes_v1.json` added (two coins live, the rest saved). The three Phase 1 fixtures are unchanged byte for byte: with no snapshot, the API's output is exactly Phase 1's.

**Tests:** 174 (109 → 174), against the real test PostgreSQL and Redis:

| File | Tests |
| --- | --- |
| test_simulated_feed.py | 15 |
| test_market_state.py | 9 |
| test_snapshot.py | 7 (incl. a reader racing 200 writes: never a mixed snapshot) |
| test_leader.py | 8 |
| test_engine.py | 14 (incl. two real ingester loops handing over) |
| test_market_live.py | 11 (incl. gzip negotiation) |
| test_contract.py | 5 (+1) |
| Phase 1 files | 105 (health test updated) |

**Mutation check:** 29 rules broken on purpose (3 of them for gzip), 29 caught (each line of the run says which test failed). Two tests were added because of it: a watchdog test where the connection lives but the lock is gone, and an "interrupted statement" test.

**Measurements (M3 Pro, `scripts/measure_ingester.py`):**

| What | Result |
| --- | --- |
| One step of the walk | 1.5 µs per coin |
| `MarketState.apply` | 1.7 µs per tick |
| One Redis batch of 32 coins (Lua) | 0.65 ms median |
| ~1,000 ticks/s end to end (32 coins every 32 ms, batches every 250 ms) | **4.7 % of one core** |
| ~10,000 ticks/s (992 coins every 100 ms) | 18.9 % of one core |
| Takeover after `kill -9` (batches normally every 50 ms) | longest silence **57 ms** median, 62 ms worst (one earlier run: 104 ms) |
| Takeover after SIGTERM | 73 ms median, 77 ms worst |
| Across 10 takeovers | seq consecutive every time; Bitcoin's first price from the new leader = the old leader's last |

**Live check (port 8016, two ingesters on the dev database):**
- `/ready` → `market: live`. `/v1/market/quotes` seq 1750 → 1752 in 1.2 s, Bitcoin moving with `source: simulated`.
- SHIB `"0.00002431368"`.
- The coin list: 200 in **0.42 ms** median (p99 0.70), 304 in 0.41 ms; with gzip 0.45 ms and **5,444 bytes instead of 17,776**. **Phase 1: 2.39 ms.**
- The quotes: 3,951 bytes, 723 with gzip.
- SIGTERM to the leader: the standby leads as term 53 "starting after seq 1761", exactly where term 52 stopped.
- Both stopped: `/ready` → `market: stale` after 5 s, still 200, and the quotes are still served.
- No 500s and no errors in the logs.

## 🔍 Findings

1. **iOS clamps SHIB to $0.0001 on its first tick.** iOS's `PriceTicker` has `minimumPrice = 0.0001`, which is above SHIB's $0.0000241, so the first tick jumps it +315 %. It's the only seed coin below that floor. iOS also takes volatility from |24 h change| / 3 rather than the sparkline. The server ports Android's model, so iOS 7A replaces both with live prices.
2. **A graceful stop could crash the ingester** (found by a flaky test run). Stopping cancelled every task, including the save loop in the middle of its `INSERT`. SQLAlchemy then refuses that connection (`PendingRollbackError`), so the final save failed and the error escaped. A SIGTERM during a deploy would hit this whenever it landed during a save. Fix: the loops check `stop` between writes, and any SQLAlchemy error on the leader's connection is `LeadershipLost`. A test holds a 200 ms save open and stops in the middle; it fails with the old code.
3. **A new leader didn't save the prices it inherited from Redis.** It marked every coin for Redis only, so `quotes_latest` stayed behind Redis's fresher prices until each coin moved again. It now marks both. Found by the engine tests.
4. **Graceful handover is slower than a crash** (73 vs 57 ms). The old leader first sends its last batch and saves, then unlocks. After `kill -9` PostgreSQL releases the lock at once and the standby starts immediately. Both are close to the normal 50 ms gap between batches.
5. **Measuring a takeover needs a marker, not timing.** Two attempts to spot the new leader's first batch by timing were wrong. A graceful leader unlocks before its process exits, so the two leaders overlap, and in a fast market every batch carries every coin. The new leader's log line ("starting after seq S") makes it exact: its first batch is S + 1.
6. **`lock_timeout` applies to advisory locks** (checked before relying on it: refused after 305 ms). **A waiter wakes 3.5 ms after the holder's backend is terminated.**

## 🧠 Backend Concepts Demonstrated

1. **A single writer with a hot standby**, elected by a session-level advisory lock.
2. **Fencing tokens:** a monotonically increasing term, checked by the storage, not by the leader.
3. **Blocking instead of polling** for takeover, with timeouts as liveness checks.
4. **Atomic multi-key operations in Redis** with Lua scripts (write and consistent read).
5. **Sequence numbers** that survive leader changes and Redis data loss (a floor plus INCR).
6. **Conflation** ("latest value wins") with separate marks per consumer.
7. **Graceful shutdown:** never cancel I/O mid-statement; hand over the exact state.
8. **Graceful degradation:** Redis down → PostgreSQL; no leader → stale but served; neither fails readiness.
9. **Build once per change:** a document cached by (catalogue version, seq), so a 304 or a 200 costs one Redis GET, and gzip is paid once per batch.
10. **Content negotiation:** two representations, two strong ETags, `Vary`.
11. **Measuring what matters for a market:** CPU per tick rate, and the silence of a takeover with continuity checks.

## 🔄 Data Flow

**A tick:** `SimulatedFeed.step()` → `Tick` → `MarketState.apply()` (memory, ~2 µs; coin marked) → within 250 ms `publish()` → Lua: term ≥ stored? → heartbeat → `INCR seq` (≥ floor) → `HSET` the moved coins → `PUBLISH` the batch. Within 5 s, `persist()` does one upsert on the lock's connection.

**A phone opens the market:** `GET /v1/market/coins` → `MarketView.coins_document()`:
1. Is the catalogue fresh? If not, one SELECT.
2. `GET ct:market:seq`. If it moved, the Lua read.
3. Built for (version, seq)? Return the bytes. Otherwise build them.

Then the ETag decides: 304 or 200.

**The leader dies:** its PostgreSQL backend ends → the lock frees → the standby's blocked `pg_advisory_lock` returns → `nextval` (a higher term) → `start()`: the catalogue, `quotes_latest`, and Redis's snapshot if it's fresher → publish the whole market (seq = old + 1).

## 📁 Important Files

| File | What |
| --- | --- |
| `app/market/ticks.py` | `Tick`, `MarketFeed`: the interface |
| `app/market/simulated_feed.py` | the apps' walk, ported; why Android's model |
| `app/market/state.py` | the leader's memory, conflation, what a tick may not do |
| `app/market/snapshot.py` | the Redis keys, both Lua scripts, fencing explained |
| `app/ingester/leader.py` | the advisory lock, the blocked standby, keepalives, the watchdog |
| `app/ingester/engine.py` | the leader's four tasks, start-up, graceful stop |
| `app/ingester/quote_store.py` | the never-backwards upsert |
| `app/ingester/__main__.py` | the process loop and signals |
| `app/services/market_view.py` | the API's per-process view, Redis first, PostgreSQL fallback |
| `scripts/measure_ingester.py` | CPU and failover measurements |

## 🧩 Important Classes

- **`Tick`, `MarketFeed`, `SimulatedFeed`, `SimulatedCoin`:** where prices come from.
- **`LiveQuote`, `MarketState`:** the leader's market.
- **`WriteResult`, `Snapshot`, `FencedError`:** the Redis side.
- **`LeaderLock`, `LeadershipLost`:** who leads.
- **`MarketEngine`:** what the leader does.
- **`MarketView`, `Catalogue`, `Document`:** the API's side.
- **`MarketQuotesResponse`, `CoinQuoteResponse`:** the new endpoint's shapes.

## 🎤 Interview Notes

- **"How do you make sure only one process writes the market?"**
  - Leader election with a PostgreSQL session-level advisory lock. It's held by a connection, so any death of the leader releases it. No expiry to tune.
  - The standby waits *inside* PostgreSQL and is woken immediately; we measured about 7 ms of extra silence after a `kill -9`.
- **"What if the old leader isn't dead, only frozen?"**
  - Fencing: each leader gets a term from a database sequence, and Redis refuses writes with a lower term than it has seen. The *storage* enforces it, so a leader that wrongly believes it leads can't do damage.
  - PostgreSQL writes go through the lock's own connection, so they fail once the lock is gone.
- **"How do clients get a consistent snapshot plus updates without missing any?"**
  - Every batch has a sequence number, written atomically with the snapshot (Lua). A client subscribes first, then reads the snapshot, then ignores batches with seq ≤ the snapshot's. That's Phase 4.
- **"Why not send every tick to Redis?"**
  - Conflation. Phones need the latest price, not history. Batching every 250 ms caps the fan-out at 4 messages per second whatever the tick rate, and only coins that moved are included.
- **"What happens when Redis goes down?"**
  - The leader keeps the market in memory and saves to PostgreSQL every 5 s. The API falls back to PostgreSQL with a circuit breaker. Every quote carries `updatedAt`, so clients can see how old it is.
- **"How do you stop a service gracefully?"**
  - Stop taking new work, let in-flight I/O finish (never cancel a statement halfway), flush the final state, release the lock. We found the mid-`INSERT` cancellation bug exactly this way.

## ✅ Learning Checklist

- [ ] I can explain why the standby uses a *blocking* `pg_advisory_lock` with a `lock_timeout`, and what each one is for.
- [ ] I can describe a scenario where two processes both believe they lead, and how the term stops the damage.
- [ ] I can explain why the write is one Lua script and not `HSET` + `INCR` + `PUBLISH` from Python.
- [ ] I know why the seq continues after `FLUSHDB` and where the floor comes from.
- [ ] I can follow a request for the coin list and say when it touches PostgreSQL, Redis, or neither.
- [ ] I can explain why cancelling a task in the middle of a database statement breaks the connection.
- [ ] I can read `/ready` and say what `market: stale` means and why it isn't a 503.

## 🔮 Future Improvements

- **Phase 3:** `CoinbaseFeed` behind the same interface, plus `PollingFeed`, `coin_sources`, the catalogue refresher, a bad-tick filter, and `stale` after 60 s. `open_24h` comes from the exchange.
- **Phase 4:** the WebSocket stream reads `ct:market:batches` (one subscription per process) and uses the seq exactly as described.
- **Phase 8:** feed lag (`received_at − quoted_at`) and fan-out lag as metrics; `kill -9` of the leader under 4,000 sockets.
- The term could be included in each batch message for debugging (left out: clients don't need it).
- `market_view` could single-flight the snapshot read when many requests see a new seq at once (each read is about 0.3 ms; not worth it yet).
