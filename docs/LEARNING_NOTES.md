# CryptoTracker API: Learning Notes

Short notes on each new idea, phase by phase. The README explains how to run things; the PHASE_N_SUMMARY files list what was built. Ideas already explained in earlier projects' notes (refresh-token rotation, Argon2 in a thread, the database rate limiter, content ETags) are only mentioned where CryptoTracker changes them.

---

## Phase 1: Foundation, Accounts and the Coin Catalogue

### A market is a different shape of problem
FlagKit sent one small document that changed a few times a day. A market changes many times a second and never stops. This phase doesn't move anything yet, but every choice already assumes it will: the coin and its price are separate tables, the price row says WHEN it was true, and the list says how long a cache may keep it (5 seconds, not an hour).

### Money is text on the wire
A JSON number becomes a `Double` in Kotlin and Swift. A double can't hold `0.1`: ten purchases of 0.1 BTC add up to 0.9999999999999999, and "sell everything" leaves dust. So money travels as text (`"67240.5"`) and each side parses it into an exact type (`Decimal`, `BigDecimal`). Percentages and chart points stay numbers: they're drawn, never summed. The rule is in one file (`app/domain/money.py`), so every later phase uses the same one.

### Exact to create, rounded to operate
`Decimal("12345678901234567890.123456789012345678")` is exact. `.normalize()` on it is not: every Decimal OPERATION rounds to the current context's precision, 28 significant digits by default, and NUMERIC(38, 18) holds 38. The output lost its last 10 digits with no error. Name the context (`MONEY_CONTEXT`) wherever money is computed. Kotlin's `BigDecimal` has the same idea (`MathContext`), but its default is unlimited.

### One amount, one spelling
NUMERIC(38, 18) hands back `67240.500000000000000000`. Sending that would be exact but noisy, and a different spelling of the same number would change the ETag. `decimal_to_text` always gives the shortest exact form. The property test checks both directions for every storable amount: text → Decimal → text gives the same text, and any padding gives the same spelling.

### Property-based testing
Instead of five hand-picked examples, Hypothesis generates thousands of amounts across the whole range (including 38-digit ones) and checks a PROPERTY that must hold for all of them. It's the right tool when the input space is huge and the rule is simple to state. (FlagKit used it for bucketing; here for a format.)

### Your library's naming helper is not your contract
`to_camel("change_24h_pct")` is `"change24HPct"` in Pydantic. The apps' developers write `change24hPct`. If the names don't match, Kotlin's serialization silently treats the field as missing (or fails) and Swift throws `keyNotFound` at runtime. The iOS app had already met the same trap in Swift's `.convertFromSnakeCase`. A ten-line function with a test removes the whole category.

### Stable ids, changeable names
`matic-network` is still the id of a coin whose ticker is now POL. Tickers change, collide across chains, and get reused; ids are forever. Phones store ids (stars, holdings), URLs use ids, and a coin is never deleted, only delisted (`is_listed = false`), because someone may still hold it.

### Coin and Quote, split by rate of change
A coin's name changes yearly, its market cap every few minutes, its price several times a second. One table would mean every tick rewrites (and locks) a whole row and invalidates everything about the coin. Two tables (and two types in the apps) let each part change at its own speed.

### `null` is information
A coin with no price yet gets `"quote": null`, not a price of 0 (a phone would show "$0.00" and a -100 % change). A coin with no supply cap gets `"totalSupply": null`, not 0. The LEFT OUTER JOIN is what keeps a price-less coin in the list at all.

### Public and private caching
Market data is the same for everyone: `Cache-Control: public, max-age=5` lets any cache between the server and the phones (nginx, a CDN) answer thousands of phones from one copy. Account data must never be stored by anyone else: `private, no-store`. The private rule is decided by path in one place, so a new `/v1/me/...` route can't forget it.

### A 304 saves the network, not (yet) the server
The 304 saved 17.5 KB per request but only 0.16 ms of server time: the server still queried and built the body to hash it. The fix is to build the answer once per change and keep it (FlagKit Phase 4), which Phase 2 does.

### A contract that can't drift
The example bodies the apps will test against are the server's real output, and a test fails the moment the output changes. Changing the wire is still allowed, but only on purpose (`UPDATE_CONTRACT=1`), and the fixture diff shows the app developers exactly what moved. The "future" fixture is the other half: proof that a client ignores what it doesn't know.

### Seeding without taking ownership
`INSERT … ON CONFLICT DO NOTHING`: the seed creates what's missing and touches nothing else. Once the ingester (Phase 2) and the catalogue refresher (Phase 3) own the rows, re-running the seed must never put a December price back.

---

## Phase 2: The Market Engine (Ingester) with a Simulated Market

### One writer, on purpose
The apps had one `PriceTicker` singleton, and that was right: two random walks would show two prices for the same coin, alternating. On a server, "a singleton" has to hold across PROCESSES and machines. So the market is written by one ingester, and a second one waits. The API processes never write it; they only read.

### A lock that belongs to a connection
`pg_advisory_lock(K)` is held by a database session. When the leader dies in any way (crash, `kill -9`, lost network), its session ends and PostgreSQL releases the lock by itself. There's no expiry to tune and no "is it dead or just slow?" guess. Compare a Redis lock with a TTL: too short and a slow leader loses it while still working, too long and the market waits after a crash.

### Wait inside the database, not in a loop
The standby calls the *blocking* `pg_advisory_lock` and PostgreSQL wakes it the moment the lock is free: 3.5 ms after the holder's backend died. Polling every second would cost up to a second of silent market. The `lock_timeout` slices are only there so the standby notices if its own connection broke.

### Fencing: the storage says no
A leader can be frozen (a GC pause, a laptop lid) long enough for the standby to take over, then wake up believing it still leads. Every leader therefore gets a TERM from a database sequence, sends it with each write, and Redis refuses a term lower than one it has seen. The check lives in the storage because the zombie is exactly the process that can't be trusted to check itself. (Kleppmann, *Designing Data-Intensive Applications*, ch. 8.)

### Atomic in Redis: a Lua script
"Update the hash, bump the seq, publish the batch" from Python is three round trips, and a reader can land between them. A Lua script runs atomically: no other command runs in the middle. One script writes, another reads the seq and the hash together. A test races a reader against 200 writes and never sees a mixed snapshot; replacing the read script with `GET` + `HGETALL` makes it fail.

### A sequence number that never goes back
Phase 4's phones will compare batch numbers, so the number must only grow, across leaders and across Redis losing its data. Redis INCRs it (simple, with one writer), and the leader passes a floor (its last seq + 1). After a `FLUSHDB`, INCR says 1 and the floor says 1,043; the floor wins.

### Conflation again, at a new layer
Ticks only MARK a coin; every 250 ms the batch sends each marked coin's latest price once. That's `StateFlow` for a slow collector, applied to Redis and every phone: at most 4 messages a second, however fast the market ticks. The marks are kept separately for Redis (250 ms) and PostgreSQL (5 s), and a failed write puts its marks back.

### Never cancel I/O halfway
Stopping a leader by cancelling all of its tasks looked fine until a stop landed in the middle of an `INSERT`. The statement is interrupted, the connection's state is unknown, and SQLAlchemy refuses to use it (`PendingRollbackError`), so the final save failed. Cancel what only touches memory; let I/O loops finish their current step and then exit.

### Degrade, don't fail
- Redis down: the leader keeps the market in memory and in PostgreSQL; the API serves PostgreSQL's prices. Every quote says when it was true.
- No leader: the last prices are still served, and `/ready` says `stale` but stays 200.

Taking every API instance out of the load balancer because prices paused would turn a degraded market into an outage.

### Build once per change, again
FlagKit built a flags snapshot once per revision. Here the list is built once per (catalogue version, seq), so a 200 and a 304 both cost one Redis `GET`: 0.46 ms instead of Phase 1's 2.39 ms. The seq is the version number that makes this cheap to check.

### Measure takeovers with markers, not clocks
Two attempts to spot the new leader's first batch by timing were wrong. A graceful leader unlocks before its process exits, so the two overlap, and in a fast market every batch carries every coin. The new leader logs "starting after seq S", so its first batch is exactly S + 1. When a measurement says something surprising, check the measurement first.

---

## Phase 3: Real Market Data

### Behind the same interface, at last
Both apps' roadmaps promised "a real WebSocket behind the same interface; the pipelines should not change shape at all". On the server that promise held: `CoinbaseFeed` and `PollingFeed` are two more `MarketFeed`s, `CombinedFeed` merges them (Flow's `merge`), and the market state, Redis, PostgreSQL and the API didn't change shape. What changed is what a tick may do, because real sources disagree, go quiet and lie.

### A WebSocket client that survives the internet
- **Subscribe at once:** Coinbase closes a connection that hasn't subscribed within 5 s.
- **A watchdog, not trust:** TCP can keep a dead connection "open" for minutes (a half-open socket). Coinbase sends a heartbeat per product every second, so 5 s of total silence means dead: close it and reconnect.
- **Full-jitter backoff:** wait `random(0, min(cap, base × 2^attempt))`. Without the randomness, every server that lost the exchange at the same moment reconnects at the same moment, again and again (a thundering herd). The attempt count resets once a connection stays up 10 s, so a server that accepts and drops can't make us hammer it.
- **Every reconnect is a fresh start:** subscribe again, and Coinbase sends the last trade of every product first. Nothing has to be caught up by hand.

### Sequence numbers say "out of order", heartbeats say "missed"
Ticker sequence numbers jump by thousands between trades, because they count every order-book event. So a jump isn't a gap, but a number at or below the last one is a duplicate or late message, and is dropped. A *missed* trade shows up differently: the heartbeat names a newer `last_trade_id` than any ticker we got. That's when the feed asks the REST API for the last trade, at most once per product every 30 s.

### Quiet is not stale
Shiba Inu traded once in 30 s. If "age" meant "time since the last trade", every quiet coin would look broken. Coinbase's heartbeat says "the last trade is still N", which is a *repeat*: it proves the price we hold is current without moving it. The leader re-sends an unchanged quote every 15 s, so its `updatedAt` reaches phones, and `stale` only means "we really don't know".

### Primary and fallback, for free
Every coin has a primary source (Coinbase for 26 of 32, CoinGecko for the rest). CoinGecko is polled for *every* coin anyway: one request for 32 ids costs the same as for 6. Those extra ticks are ignored while Coinbase's price is fresh and take over the moment it isn't. A Coinbase outage then costs nothing and loses no coin. Coinbase's first tick after the outage takes the coin back.

### One bad tick must not reach every phone
A trade 50 % away from the market (a fat finger, a broken message) would show on every screen and, from Phase 7, fire every alert. So a jump bigger than `max(5 %, 50 × the coin's typical move)` is *held*, and the next real price decides. A repeat can't confirm (it's the same trade again), but a second source can: CoinGecko agreeing that Bitcoin really fell confirms Coinbase's jump. Only a *fresh* price is protected: after an outage, any price is believable.

The live-market test found a bug here. A confirmation used to apply the *confirming* tick, so Coinbase's jump confirmed by CoinGecko left CoinGecko's price in place. Coinbase's heartbeats repeat *its* price, which we no longer held, so a quiet coin sat on the fallback until its next trade. Now the held tick is applied, and the confirming one is judged by the usual rules.

### Floats can't be money, even on the way in
CoinGecko sends `3.210821887336593e-06`. `json.loads` turns that into a binary float before any code sees it. `json.loads(body, parse_float=Decimal)` makes every number the exact Decimal of its text, so nothing ever passes through float. Then polled prices keep 8 significant digits: a float's last digits are noise, not cents somebody paid.

### A rate limit is per key, so the bucket lives in Redis
The worker and the ingester both call CoinGecko with the same key (or IP). Two in-memory buckets would each spend the whole budget. One token bucket in Redis, taken by a Lua script that reads Redis's own clock, is shared by every process. A 429 sets a shared "blocked until", so the process that wasn't refused backs off too. The bucket fails open: it guards against a bug or a retry loop, and must never be why the market stops.

### The id never changes; the symbol does
Render's symbol went from RNDR to RENDER, and CoinGecko is asked *by id*, so `render-token` is still `render-token`. The refresh updates the symbol and tells the worker to remap sources at once: RNDR-USD is delisted, but RENDER-USD trades, so Render moved from the polled fallback to live trades without anyone touching it. Phones keyed by id never noticed. MATIC is the other kind of change: migrated to POL (a *different* coin), its CoinGecko data frozen since February. The catalogue says so (`rank: null`, `market_data_at` from February) and the quote says `stale`. Delisting it is a decision for a human, not for a cron job.

### The truth can be null; a glitch shouldn't be
A field that comes back null keeps its last good value, except where null *is* the truth: an unranked coin, or a coin with no fixed supply. Telling the two apart is a per-field decision, written down next to the field.

### What only the real thing found
Every test passed, and the live check still found three bugs, all at the seams between "correct" rules:
- **Pretend vs real:** "never go back in time" is right between real prices, but a *simulated* price dated December blocked CoinGecko's real (February) MATIC price forever. Times only compare between real sources.
- **A library default:** `websockets` waits 10 s for a dead peer to answer our close frame. The watchdog's 5 s became 15 s, and a shutdown took 10 s. Defaults are decisions someone made for a different program; read the timeouts of every network call.
- **Two rules that each made sense:** "a fallback is used while the primary is stale" plus "a repeat never moves a price" left a quiet coin on CoinGecko for minutes after Coinbase came back. The primary's heartbeat is now judged like a trade.

And the measurement itself was wrong at first: start-up batches waiting in a buffer were timed when read ("p99 71 s"). Dump the raw data before believing a percentile.

### Testing a network client without the network
- **Recordings:** 10 s of Coinbase's real feed and CoinGecko's real answers, replayed through the parser. Real data catches what hand-made examples miss (the snapshot tickers' old times, float formats).
- **A fake exchange:** a real WebSocket server on 127.0.0.1 that drops the connection, goes silent, loses a trade, or isn't there at all. The client under test is the real one, and so is its timing.
- **A dead peer in raw TCP:** it accepts the handshake, then never sends or reads another byte. A WebSocket server library always answers a close frame politely, so it can't play a machine that vanished.
- **One opt-in live test** (`LIVE_TESTS=1`), for the one thing no fake can check: that the real services still speak the format we expect.

---

## Phase 4: The Live Stream to the Apps

### One upstream, thousands of downstreams
Each API process keeps ONE Redis subscription and its own copy of the whole market. A phone never touches Redis: its subscribe is answered from memory. That makes a reconnect storm (2,000 phones in a second) cost zero Redis reads. Android analogy: one `Flow` collected once into a `StateFlow`, with every screen reading the `StateFlow`, rather than each screen opening its own network call.

### Subscribe first, then read
To join a live stream without missing anything: subscribe to the changes, wait for the confirmation, THEN read the snapshot. Any change after the snapshot arrives as a message; one already in the snapshot has a seq ≤ the snapshot's, and is ignored. The other order (read, then subscribe) has a window in which a change is in neither. Per phone, the same rule becomes "no `await` inside `subscribe()`": joining the listeners and copying the state happen in one step of the event loop, so no batch can land between them.

### Conflation: a set, not a queue
A phone on 5 s that's sent 20 batches per period doesn't need 20 messages, only each coin's latest price. So each phone keeps the SET of coins that moved, and the price is read from the hub when it's time to send. Memory per phone is bounded by the catalogue (32 coins), however slow the phone is. A queue would grow without limit behind a slow phone. This is `StateFlow` vs `SharedFlow(replay = ∞)`.

### A slow phone must only slow itself
Each phone has its own sender task. A phone that stops reading fills its TCP buffer, then uvicorn's, then our send waits. Only that phone's task waits; the hub never waits for anyone. After 10 s the send gives up and the phone is closed with `slow_consumer`. uvicorn writes a frame only once the socket can take it, so giving up never leaves half a frame on the wire.

### One writer
The receiver never sends; it puts answers (snapshot, pong, error) in the outbox and wakes the sender. With two writers, a `quotes` built before a subscribe could go out after its snapshot and overwrite newer state on the phone. One writer per connection makes the order a fact, not a hope.

### Sequence numbers make the server honest
`seq` numbers the market's batches. The hub ignores a batch at or below its seq (a duplicate). A jump means a batch was lost (a Redis hiccup): the hub applies what it got, then rereads the snapshot and sends phones the difference. The phone's rule is simple: after seq S, its coins are exactly the market at S.

### Deploys: say goodbye, with a random "come back in"
On SIGTERM every phone gets `closing {retryMs: random 1–10 s}`. Without the randomness, every phone of a restarting server comes back in the same second (a thundering herd). The measurement found a twist: uvicorn's own shutdown closes every WebSocket itself, within 0.1 s, with no reason and no wait. Our goodbyes have to go out BEFORE uvicorn is told about the signal. FlagKit's SSE streams didn't hit this because uvicorn waits for HTTP responses instead of closing them.

### Push what time does
A price going stale is an event no batch announces. The hub keeps a min-heap of "turns stale at" moments, checks it every second, and pushes the coins whose moment passed with `"stale": true`. That's the same structure a timer wheel or a scheduler uses: the next deadline is always at the top.

### Measuring a WebSocket server
- **Measure at the phone:** "how old is the freshest quote when the phone gets it" includes batching, pacing and the network.
- **Memory per socket** = RSS with N phones minus RSS before, over N, taken as a median of samples.
- **CPU per 1,000 phones** = process CPU time over wall time.
- **A storm** is measured by stopping a server under load and counting reconnects per second on the other.
- **The client load generator costs CPU too:** report it, so nobody mistakes the client's limits for the server's.
- **The kernel has limits** (the listen backlog: 128 on macOS) that show up only at thousands.

### Compression is a trade, so measure both sides
Per-message deflate keeps a compressor per connection, and its history makes a stream of similar JSON messages ~9× smaller (4.3 KB → 0.46 KB). The price is ~40 KB of memory and ~3–4 % of a core per 1,000 phones. For phones on mobile data, whose radio stays awake for every byte, that's worth it.


---

## Phase 5: Candles and Charts

### A candle is a summary you can merge
A minute candle (open, high, low, close, volume) sums up every trade of its minute. The leader builds it in memory and writes it every 5 s, so the same minute is written up to 12 times, and again by a new leader after a takeover. That only works if partial candles **merge**: the earlier `open_at` keeps its open, the later `close_at` keeps its close, high takes the max, low the min, volume adds up. Then the order of the writes doesn't matter, and a Hypothesis test checks it over random splits and orders. The SQL upsert is the same rule, column by column (`CASE WHEN excluded.open_at < candles_1m.open_at ...`).

### Provisional, then final ("trust, but verify")
The ingester's minutes come from Coinbase's ticker channel, which batches trades under load: the price path is right, some trades and their sizes are missing. Every 5 minutes the worker asks Coinbase for its own candles of the minutes that closed and replaces ours (`final = true`), and the leader never touches a final minute again. Measured live: our close was identical in 100 % of minutes, our open in 94 % (batching costs an occasional first trade). A minute with no trades comes back from Coinbase as a flat zero-volume candle: "quiet", not a gap. The same call fills every gap (the ingester was down, a leader change): nothing has to detect a gap first, because the exchange's answer simply has those minutes. Android analogy: an optimistic local write that the server's answer later overwrites.

### Partitions by day, created before they're needed
46,080 minute rows a day, kept 14 days. Partitioned by day, "the last 24 hours" opens 2 of 18 partitions (measured with EXPLAIN), and deleting a day is DROP TABLE, with no VACUUM. The catch: an INSERT into a day without a partition fails, and on the leader's connection any failure means "step down". So partitions are created ahead (the worker, daily), and the leader checks before writing a day it hasn't seen, on a separate session. CREATE + ATTACH instead of `PARTITION OF` keeps the parent's lock light. TrackLite taught the pattern.

### Roll-ups recompute, they don't add
Hours come from minutes, days from hours, recomputed for a sliding window every minute (`INSERT ... SELECT ... GROUP BY ... ON CONFLICT DO UPDATE ... WHERE ... IS DISTINCT FROM ...`). Recomputing is idempotent: a corrected minute, a late minute, two workers running the job at once all give the same hour. A running total would count a corrected minute twice. The `IS DISTINCT FROM` makes "nothing changed" write nothing and report nothing.

### Cache until exactly when it changes
A chart shows closed buckets only, so its content is fixed until the next bucket closes: a 1D chart can be cached ~5 minutes, a 1Y chart until tomorrow. The response says when (`nextUpdateAt`), and the Redis key expires then. When the past changes (the exchange's minutes, a filled gap, new history), the worker increments the coin's **generation** for that table, and cached charts built from an older generation stop matching. Nothing has to find and delete keys.

### Two clocks are two clocks
The cache first used Redis's `EXPIREAT` with a deadline computed by the API. The tests freeze the API's clock two days in the past, so every entry expired as it was written. Production clocks drift too, less, but enough for the same bug in milder form. Count the seconds yourself (`EXPIRE`), on one clock.

### One definition of "24 h change"
Coinbase sends `open_24h`; CoinGecko sends its own percentage over many exchanges. When CoinGecko took over during a Coinbase outage, the percentage jumped although the price didn't. With candles there's one reference for every source: our own price 24 hours ago, read every minute from `candles_1m` by the leader.

### Measure the upstream, not only yourself
The first live run fetched history one call at a time and finished a sixth of it in its 90 s budget. Coinbase answers a candles call in 2–4 s, on its side. The calls are slow, not heavy, so four coins at a time cost nothing and finish the history in one run, still inside the shared rate budget.

### "Every 5 minutes" doesn't mean "one at a time"
A scheduler starts a job on time; it doesn't wait for the previous one. arq makes each cron tick unique, but the run at startup is a different job, and a slow first run (years of history) easily lasts past the next tick. Live, two syncs overlapped and both failed creating the same bookmark. The fix has two halves: make the overlap impossible (an advisory lock: `pg_try_advisory_lock`, skip if taken) AND make the code survive it anyway (`ON CONFLICT DO NOTHING`). The lock is session-level, on a connection held for the run, so a crashed worker can't leave it stuck, which a Redis key with a guessed TTL could.

---

## Phase 6A: Your Watchlist, Settings and Currencies

### Idempotency is a design choice, not a retry library
"Star bitcoin" is `PUT /me/watchlist/bitcoin`, and (user_id, coin_id) is the primary key. The coin id names the thing being created, so a phone that times out and retries gets `200` and the same list, never a duplicate. `DELETE` returns `200` when there was nothing to delete, for the same reason: the retried request must not fail. Android analogy: `@Insert(onConflict = IGNORE)` on a table whose key is the coin id.

### An order where a move writes one row
Integers (`sortIndex`) renumber the whole list on every drag, and two phones renumbering the same rows undo each other. Fractional keys (base 62, "a key between any two keys") change one row per move. Keys grow when you keep inserting into the same gap, so the service re-keys the list when one gets longer than 24 characters. Ported from RoamReady, tests included: the same problem gets the same proven solution.

### Don't make the phone sort
The sort keys stay on the server. Every watchlist call answers with the whole list in order, and the phone replaces its copy. Two reasons. Byte order vs locale order: in a phone's default comparison, "a" < "B", while our keys need "B" < "a". And "apply this change to your local list" is logic that would be written twice, on two platforms, and differ.

### One writer per person
Every watchlist change starts with `SELECT … FROM users WHERE id = :me FOR UPDATE`. Two phones starring at the same instant would otherwise both read "the last key is W" and both write "X". The lock serializes one person's writes and nobody else's, and costs nothing because one person's taps are seconds apart.

### What syncs and what stays on the phone
If a setting should follow you to a new phone, it's an account setting: the currency. If it describes this phone, it stays on the phone: the tick interval (mobile data vs Wi-Fi). There's no settings row until the first change, so existing accounts need no backfill. A `PATCH` upserts only the fields sent, so two phones changing different settings at once both win.

### Reference data: fetch from a bookmark, say when it's old
The worker asks Frankfurter for the days after the newest rate it has: the first run fetches 16 years in one call; most hourly runs ask for "tomorrow" and get "nothing yet". Weekends have no rates, so the rate for a day is the last one published on or before it. When the newest rate is older than a long weekend, the API still answers, and says `stale`.

### "Latest row per group": measure the textbook answer
`DISTINCT ON (quote) … ORDER BY quote, day DESC` reads well, but the index is (quote, day) ascending, and "quote ascending, day descending" is neither that order nor its reverse. PostgreSQL sorted all 12,648 rows on every request. A `LATERAL` subquery with `ORDER BY day DESC LIMIT 1` per currency walks the index backwards and stops at the first row: 9.7 ms → 0.06 ms. A test runs EXPLAIN with sequential scans off and fails on any Sort.

---

## Phase 6B: The Portfolio as a Ledger

### Store what happened, compute the rest
The apps store holdings ("0.5 BTC at 40,000"), a running total. A total can't record a sale, so there's no realized profit, and an edit rewrites history without a trace. A ledger stores events (BUY, SELL, TRANSFER_IN) and derives positions, cost basis and profit from them, so they can never disagree with the history. Android analogy: in MVI the events are the truth and the UI state is a reduction of them; `replay()` in `app/domain/ledger.py` is that reducer.

### FIFO in one paragraph
Every coin that comes in opens a lot ("0.5 BTC that cost 20,010, fee included"). A sale takes coins from the oldest lots first. Realized profit = what the sale brought in − what the sold coins cost. Cost basis = what the coins still held cost. A partly sold lot keeps its cost in proportion; a lot sold completely gives up exactly its remaining cost, so no dust is left after a full exit.

### The balance rule is about every moment, not the end
"Buy 1, sell 1" balances in total, but not if the sale is dated before the buy. So every write replays the coin's whole ledger after the change and fails at the first moment that goes negative. That's why an edit or a delete can be refused too: deleting last year's buy breaks the sale that relied on it. A new BUY can never break anything, so it skips the replay.

### Idempotent creates with ids from the phone
The phone makes the UUID when the person taps Save and keeps it with the unsent request. A retry sends the same id: the server finds it, compares the content, and answers `200` with the stored row. A different content under the same id is a client bug (`409 TRANSACTION_ID_TAKEN`), not a second purchase. Deleted rows keep their id (soft delete), so a late retry can't resurrect them.

### A lock row that also carries the version
Every write begins with `INSERT INTO portfolios … ON CONFLICT (user_id) DO UPDATE SET version = version + 1`. That one statement takes the person's row lock (a second write waits) and bumps the number the cached value history is checked against. A failed write rolls back, and its bump with it. Two phones selling the same Bitcoin at the same instant: the second waits, then sees the first sale and gets `409 INSUFFICIENT_BALANCE`. The test makes the race happen every time by pausing after each balance check; without the lock both checks pass.

### Lock order prevents deadlocks
The worker's FX pass updates transactions and bumps versions. If it updated transactions first and then took the portfolio rows, it would deadlock with a phone that holds its portfolio row and is editing one of those transactions. So it takes the `portfolios` rows first (in a fixed order), like every user write does, then updates.

### Historical rate for costs, current rate for values
A cost is a fact of its day: a European who paid 40,000 EUR has a cost of 40,000 EUR forever. So each transaction stores its day's rate, and a report in currency C converts each transaction with C's rate on that same day. Only the current value uses today's rate. (Accounting calls these the historical and current rates.)

### Provisional, then final, again
A euro purchase entered at 10:00 can only get yesterday's rate: the ECB publishes today's around 16:00. The transaction records which day's rate it has (`rate_date`), and the worker's hourly FX job swaps in the day's rate once it exists, as Phase 5's worker replaced provisional minutes with the exchange's. A Saturday purchase keeps Friday's rate for good, because that is the rate in force on a Saturday.

### The value history: one running sum, not one sum per point
"Coins held at moment T" for 366 moments × 32 coins could re-add the ledger 11,712 times. Instead, merge the transactions (+amount / −amount) with one zero "marker" row per (moment, coin) and take ONE running sum per coin over that timeline (a window function). At each marker, the running sum is the holding. Prices come from one backward index probe per marker, bounded by a lookback so the partitioned minute table is pruned to a day or two.

### Keyset pagination
`OFFSET 50` re-reads 50 rows and shifts when a transaction is added while you scroll. The next page starts after the last row's `(executed_at, id)` instead: a row comparison served by the index, stable under inserts. The cursor is opaque: the phone passes it back and never builds one.

---

## Phase 7A: Price Alerts That Fire Once

### A sorted list instead of a loop
"Which of 100,000 alerts does this price fire?" is a loop if the alerts are a list, and a binary search if they are sorted by target. Per coin and currency, the armed "rises to" targets are kept in order; every target at or below the new price fires, and that's a prefix of the list (`bisect_right`). Measured: 3.5 µs per price against 100,000 alerts, against 138 µs to loop over one coin's 3,125. Android analogy: a Room index turns a scan into a lookup; `app/domain/alert_book.py` is that index, in memory.

### Why "every armed target at or below the price" catches jumps
An armed alert's condition was false when it was armed. So if its target is now at or below the price, the price crossed it, however big the move: 69,900 → 70,300 in one trade fires "above 70,000" and "above 70,200". Each fired alert leaves the list, so the next price can't fire it again. There's no "previous price" to keep.

### Decide in memory, confirm in the database
The tick path only decides (microseconds); a flush every 250 ms writes every firing of that moment in ONE statement: a data-modifying CTE that updates the alerts `WHERE version = <the version the engine saw> AND status = 'ACTIVE' AND armed` and inserts a notification only for the rows that matched. An alert edited, paused or deleted a millisecond earlier doesn't match, so nothing fires. Two leaders, a retry or a stale copy all end at that WHERE: that's what "exactly once" means here.

### Versions make every update order-independent
Every write to an alert bumps its version, and the in-memory book never lets an older version replace a newer one. So it doesn't matter whether the sync's re-read or a firing's result arrives first; and a firing refused at version 3 doesn't erase version 4 that the sync already brought.

### Polling the truth instead of a message bus
The ingester asks PostgreSQL "what changed in the last ~11 s?" every second (0.15 ms on 100,000 rows). Re-reading an overlap covers transactions that committed out of order, and versions make re-reading harmless. A pub/sub message can be lost; a poll of the truth can't. A deleted alert can't be seen by a poll, so it stays in memory until it would fire, and the firing finds no row.

### Hysteresis
A repeating "above 65,000" with a price wobbling 64,999 / 65,001 would notify every second. After firing, it waits until the price falls back to 65,000 − 0.5 % before it can fire again. Thermostats do the same.

### Never hold the one connection long
The leader has ONE connection, and the lock check waits for it and gives up after 2 s. The full reload of 100,000 alerts in one query held it for 370 ms: at ~550,000 alerts the leader would have stepped down every 10 minutes. Now it loads pages of 5,000 (≈ 21 ms each) on an index that matches the page order, with the event loop free between pages.


---

## Phase 7B: The Alert Reaches the Phone

### The outbox is the row you already write
"Fire the alert" and "send the push" are two jobs, and doing them as two writes leaves a gap: crash between them and a push is lost (or sent for an alert that never fired). The transactional outbox closes the gap by writing the message to send in the same transaction as the event. Here the notification row IS the outbox: the firing statement writes it with `push_state = 'PENDING'`, and the worker moves it along. Android analogy: WorkManager's own database — you enqueue work in a transaction, and it runs even if the app dies right after.

### A hint for speed, a sweep for truth
After each flush the ingester announces the new ids (Redis publish + an arq job): that's the fast path, a push about 200 ms after the price. If Redis is down or the message is lost, nothing is lost: every 5 s the worker sweeps rows whose `push_next_at` has passed. The announcement can fail freely because the row doesn't depend on it. Same shape as 7A's polling: the database is the truth, messages only make things faster.

### Leases, not locks, around slow calls
The worker claims rows (`SENDING`, a 60 s lease), commits, and only then calls FCM: no transaction stays open while Google answers. If the worker dies, the lease runs out and the sweeper takes the row again. If it was only slow, its late result must not win: the record is `WHERE push_state = 'SENDING'`, so a row someone else already finished stays as it is. Phase 2's fencing token in a new place.

### At least once, shown once
FCM might accept a push a moment before the worker dies; the row then goes again. Exactly-once delivery to a phone can't be built, so make the duplicate harmless: every push carries a collapse key (`alert-<alertId>`), and the phone replaces rather than adds. The stream's `alert` and the push carry the same `notificationId` for the same reason.

### A queue in PostgreSQL: SKIP LOCKED
`SELECT … FOR UPDATE SKIP LOCKED LIMIT n` gives each worker rows nobody else holds, without waiting. Two sweepers at once split the rows by timing (a test saw 38/22) and never take the same one. The limit keeps one run small after an outage: a backlog goes out in bounded runs.

### Retry the temporary, stop the permanent, drop the stale
FCM's answer decides: a dead token (app uninstalled) is forgotten and never retried; a temporary error (quota, Google unavailable) waits 2, 4, 8 … at most 60 s, up to 5 attempts; and a push that couldn't go out within 10 minutes is `EXPIRED` — "Bitcoin above $65,000" may no longer be true. Correct retries need all three.

### A partial index sized by the work
The sweeper runs every 5 s for ever and usually finds nothing. An index on `push_next_at` only for PENDING / SENDING rows holds just the in-flight rows (8 KB next to a million delivered ones): 0.5 ms per sweep instead of a 270 ms scan that grows with history.

### One crash, one buzz
When several of one person's alerts are delivered together, they become one push: "4 price alerts" with three titles. The notifications list still has all four.

### A device is an installation, not a person
The app makes an id once per installation and sends it at login. Sessions and the FCM token hang off it, which makes three things simple: logout stops that phone's pushes; logging in as someone else on the same phone takes it over (the old sessions end, the old device row goes); and a token can only belong to one installation.

### A permission on a long-lived connection must expire too
The stream's `auth` checks the token once, but the connection can live an hour or more. The server keeps each connection's deadline and signs it out at that moment (`auth_expired`), so an old token can't keep listening. The deadline is stored in the event loop's clock, which never jumps when the system clock is corrected.

### State conflates, events don't
On the same socket, quotes are state (only the newest price matters, so they're merged) and alerts are events (each one counts, in order). Mixing those up would drop alerts under load.


---

## Phase 8A: Running It Like Production

### One image, many processes
The API, the ingester, the worker, the migration and the seed are the same image with a different command. What you test is what runs, and a deploy is one build. Settings come from the environment (12-factor), secrets as files the container reads (`/run/secrets/firebase`), never baked in. Android analogy: one APK, several entry points (an Activity, a Service, a WorkManager job).

### A network with no way out, and which network a name means
`internal: true` gives the API and Redis no route to the internet at all: even a compromised API process can't send data anywhere. The subtle part: a container on two networks resolves a shared name (`db`) on EITHER one. Our ingester reached PostgreSQL over `outside`, so cutting its internet cut its database and the market lost its leader for 20 s. Names that exist on one network only (`db.internal`) make the path explicit.

### nginx in front of WebSockets
The handshake is an HTTP GET with `Upgrade: websocket`; nginx must forward `Upgrade` and `Connection` (and, in a location with its own headers, every other header again), not buffer, and keep the connection longer than the heartbeat. `resolve` re-reads Docker's DNS every 5 s, so restarted replicas are found without a reload.

### A health check whose probe never finishes
nginx's passive check (`max_fails`) marks a server down after a failure and lets it back when a probe request completes. For a WebSocket, "completes" means the phone disconnected: an hour. One refused connect per replica during a rolling restart shut both out while they sat idle. Long-lived connections get their own upstream without the passive check, and `least_conn` so new sockets fill the emptier replica.

### Drain vs crash
A planned restart says `closing` with a spread `retryMs` (4,000 phones back in 10 s, no storm). A crash just drops the socket, and the client's back-off with jitter does the spreading (2,002 phones back in 5 s). Both must work; chaos tests check both. And a crashed process needs a restart policy, or it stays dead.

### Metrics: read what you already count
A market's health is a handful of numbers: is a leader present, how late are prices (per source), how stale is the market, how old is a batch when an API gets it, how many phones were too slow, did pushes go out. The code already counted most of it for its logs; Prometheus reads those integers at each scrape (pull), so the price path pays nothing. Only distributions need a histogram, observed once per batch, never per quote per socket.

### Labels are a budget
`route="/v1/me/alerts/{alert_id}"` is one time series; `route="/v1/me/alerts/0b1c…"` is one per alert, for ever. Label by template, never by id. (FastAPI 0.165 moved where the template lives: the prefix had to be rebuilt.)

### An alert says what users feel, and holds before it pages
"No leader for 30 s", "a fifth of the market stale for 2 min", "every push failing for 5 min". `for:` keeps a deploy's blip from paging. And one threshold doesn't fit things that are normal at different scales: a streamed price is 0.2 s late, a polled one 30 s.

### A trace through a queue
A trace is a tree of timed spans sharing one id. Inside a process the context follows the code; through a queue it must be carried: the ingester puts the W3C `traceparent` in the job's arguments, and the worker starts its span with it as the parent. One picture then shows the firing statement, the 37 ms in the queue and FCM's 556 ms. Sample one trace in ten, but keep the rare important ones (`alerts.fire`) always.

### Libraries that do nothing, silently
An OpenTelemetry instrumentor is a singleton: the second `instrument()` call does nothing, with no error, and SQLAlchemy decides at connect time whether a connection fires events. Every "it's instrumented" needs a test that looks for the span.

### Chaos: one thing at a time, under load, measured
Hold thousands of realistic clients, break exactly one thing, and watch what the users see (connected, behind, reconnects, failed connects). The two real bugs of this phase appeared only like that: neither shows with one client, and neither shows in a unit test.

### Measure a trade-off before choosing
Per-message deflate doubles a socket's memory (49 → 100 KB) and shrinks its traffic 8.6×. For phones on mobile data, that's an easy yes, now that it's measured.

## Phase 8B: Fuzzing and the Final Load Test

### Fuzzing from the schema
Schemathesis reads `/openapi.json` and generates requests for every operation: valid ones (a 4xx is then a bug: "valid rejected"), invalid ones (a 2xx is a bug: "invalid accepted"), and anything that 500s. It found what no hand-written test asked: a number where a date belongs, a percentage of 5×10²⁷. It also checks the schema tells the truth: we promised `percent > 0`, the code refused 0.001. Android analogy: Monkey for your API, but it reads the screen's contract first.

### Lax parsing is a bug at a boundary
Pydantic's lax mode turns `0` into 1970-01-01 and `"1"` into `true`. Inside your code that's convenient; at the edge of an API it means a client bug becomes stored data, with a 200. `IsoInstant`, `IsoDay` and `BoolIn` refuse anything but the documented text. And a bound written in the type (`ge`, `le`) is checked before your code runs; a bound in your code comes after the rounding that crashed.

### Stateful fuzzing and the harness's own bugs
Following the schema's links (create → read → change → delete) tests sequences. But a harness can lie: our pinned id overrode the id the link produced, and a deleted fixture looked like a server bug. Read every finding; keep the false ones out of the baseline by fixing the harness.

### Fuzzing a conversation
A WebSocket isn't request → response, so no schema can drive it. Write a model of the protocol (what each message should answer), let Hypothesis write random conversations, and compare. The hard part is knowing where one answer ends: a ping with a unique id after every message is a barrier, because the session answers in order.

### Open loop, and checking the measurement
A closed-loop generator waits for each answer, so it slows down exactly when the server does and hides the delay (coordinated omission). Ours schedules requests at a fixed rate and measures from the scheduled time. It also reports its own lateness: if the generator falls behind, the numbers are about the generator. And a load generator killed mid-run kept sending for 15 minutes: always check what's still running.

### Stop-the-world garbage collection
Reference counting frees most Python objects at once; the cyclic collector runs by generations. A FULL collection walks every tracked object and stops the whole process: every request and socket on that replica waits. Under load it was ~200 ms every ~12 s, on both replicas within a second. Two knobs: `gc.freeze()` after startup (the app's own 174,000 objects are never walked again), and a larger young generation, so a request's objects die before they're promoted. Measure first: `gc.callbacks` timed each collection into a histogram. Android analogy: ART's "GC paused" and why Android made its collector concurrent.

### Profiling a live process
Python 3.15's sampling profiler attaches to a running process (`python -m profiling.sampling attach <pid>`) and costs it almost nothing. Inside a container it needs ptrace: `docker exec --privileged -u root`. It answered "is it CPU?" (no: 12%) and pointed at gzip, JSON and the GC.
