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
