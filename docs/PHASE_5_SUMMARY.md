# Phase 5 Summary: Candles and Charts

## 🎯 Phase Goal

Give every coin a price history the apps can chart, built from the live market and checked against the exchange:
- 1-minute OHLCV candles from the ingester's ticks, late ticks still landing in their minute;
- `candles_1m` partitioned by day (TrackLite's way), kept 14 days; hours and days rolled up by the worker and kept forever;
- gaps filled and history backfilled from Coinbase's REST candles (rate-limited), including a first run that loads years of daily history;
- `GET /v1/market/coins/{id}/chart?range=LIVE|1D|7D|1M|1Y|ALL`: the right resolution per range, at most ~300–366 points, cached in Redis until the next bucket closes;
- the 24 h change computed from our own candle 24 hours ago, and the 7-day sparkline from our hourly candles, replacing the seed values.

## 🧱 What Was Implemented

**The rules, pure (`app/market/candles.py`):**
- Buckets: `floor_to(time, width)`, minute / hour / day, all UTC.
- `PartialCandle`: open, high, low, close, volume, plus `open_at` / `close_at` (when the first and the last price of the minute were seen). `add(price, at, size)` and `merge(other)`:
  - open from the EARLIER `open_at`, close from the LATER `close_at`;
  - high = max, low = min;
  - volume adds up, and `None + x = x` (CoinGecko and the simulated market have no sizes).
- `CandleBuilder`: the open minutes per coin in the leader's memory. `take()` hands them over for writing; `put_back()` returns them after a failed write, merged with any newer prices.
- Exchange formats: `parse_coinbase_candles` (`[time, low, high, open, close, volume]`, newest first, floats parsed as `Decimal`, inconsistent rows skipped and counted), `candles_from_points` (CoinGecko's `[ms, price]` points grouped into hours or days).
- Chart ranges: `RANGES`, `chart_window(range, now, first)` → start, end, bucket width, `next_update_at`, origin. `MAX_POINTS = 366`.

**The tables (`app/models/candle.py`, one migration):**
- `candles_1m`: `PARTITION BY RANGE (bucket_start)`, one partition per UTC day (`candles_1m_YYYYMMDD`). Primary key (coin_id, bucket_start); `final` flag; `ohlc_consistent` check (low ≤ open, close ≤ high). No foreign key (a partitioned table referencing coins makes every partition's DDL heavier, and the ingester only writes known coins).
- `candles_1h`, `candles_1d`: plain tables with a foreign key to coins.
- `candle_sync`: one bookmark per (coin, resolution): venue, `synced_until`, `oldest_at`, `history_done`.
- `coins.sparkline_source`: `seed`, `coingecko` or `candles`.
- Alembic ignores the reflected daily partitions (`include_object`), so `alembic check` stays clean.

**Partitions (`app/services/candle_partitions.py`):**
- `create_missing_partitions(days)`: `CREATE TABLE … (LIKE candles_1m INCLUDING DEFAULTS INCLUDING CONSTRAINTS)` then `ALTER TABLE … ATTACH PARTITION`, under advisory lock 7501, so two creators can't collide.
- `drop_old_partitions`: DETACH, then DROP, for days older than the retention (14).
- The worker runs `maintain_partitions` at start and daily at 00:05 UTC (3 days ahead).

**The leader's writes (`app/ingester/candle_store.py`, `engine.py`, `state.py`):**
- `MarketState` sends every ACCEPTED price (stored, not a repeat) to the builder: no held fat fingers, no ignored fallbacks. A price more than an hour old on arrival is a quote but not a candle (found live).
- Every 5 s, after the quotes: `PartitionGuard.ensure(days)` (a separate session, cached per day, also creates the next day), then `save_candles`: ONE `INSERT … ON CONFLICT DO UPDATE` for all the open minutes, the merge rule in SQL (`CASE` on `open_at` / `close_at`, `LEAST`, `GREATEST`, `COALESCE` sums), `WHERE candles_1m.final IS FALSE`. On the leader's connection, so a fenced-out leader can't write.
- A failed guard or write puts the candles back (merged), and they are retried at the next tick; a failed guard never costs the leadership.
- `Tick.size` from Coinbase's `last_size`.
- **The 24 h change:** every 60 s the leader reads, per coin, the close of the last minute that ended by now − 24 h (at most 15 minutes older; `DISTINCT ON`). The change is computed from it first, then from the source's `open_24h`, then the previous change. One definition, whichever source is primary.

**The worker's jobs (`app/services/candle_sync.py`, `app/worker/__init__.py`):**
- **`sync_candles_job`, every 5 minutes:** for each Coinbase coin, Coinbase's own minutes from the bookmark to the last closed minute, 300 per call, written with `final = true`, each minute classified as **filled** (we had nothing), **quiet** (we had nothing because nothing traded: the exchange's zero-volume minute), **corrected** (ours differed) or **confirmed**. One run at a time (advisory lock 7502). The bookmark moves per page; a 90 s budget per run; four coins at a time, each on its own session.
- **First run:** 24 h of minutes, 31 days of hours, and days walking backwards until Coinbase returns an empty page (BTC: 2015-07-20). CoinGecko-only coins: `market_chart` days=31 (hours) and days=365 (days), written with `DO NOTHING`; after that, days=2 once an hour. Only with real prices (`CANDLE_BACKFILL`, or `MARKET_FEED=live`).
- **Rate limit:** a Redis token bucket `coinbase_rest` (300 calls/minute) shared by every process; a 429 blocks everyone for 10 s.
- **`rollup_candles_job`, every minute at second 10:** the last 3 closed hours from minutes, the last 2 closed days from hours. `INSERT … SELECT … GROUP BY … ON CONFLICT DO UPDATE … WHERE (…) IS DISTINCT FROM (…) RETURNING coin_id`: only rows that really changed are written and reported. Open and close are taken by time (`array_agg … ORDER BY`), volume summed.
- **`sparklines_job`, hourly at minute 2:** a coin with ≥ 150 of the last 168 hours gets its sparkline from `candles_1h` (`sparkline_source = 'candles'`); the catalogue refresh then leaves it alone.
- **Cache generations:** every changed (table, coin) gets `INCR ct:candles:gen:{table}:{coin}`.

**The chart (`app/services/chart_service.py`, `app/api/routes/market.py`):**
- `GET /v1/market/coins/{id}/chart?range=` (default `1D`): one `GROUP BY date_bin(width, bucket_start, origin)` over the right table, open/close by time, between `start` and `end` (closed buckets only).
- `ChartWindow`: `end = floor(now − grace, width)` (8 s for minutes, 20 s for rolled-up tables), `nextUpdateAt = end + width + grace`. ALL's buckets end at yesterday's midnight (found live).
- **The cache:** a Redis hash `ct:chart:{coin}:{range}` with the JSON body, its gzip, the ETag, the generation it was built from and `next`. Valid while `now < next` and the generation still matches. `EXPIRE` in seconds counted on our own clock.
- **Single flight per process:** an `asyncio.Lock` per key; the waiters re-check the cache when they get it.
- `Cache-Control: public, max-age=min(60, seconds until nextUpdateAt)`, ETag / `304`, gzip served as stored when the phone accepts it.
- Redis down: charts are built from PostgreSQL every time, and still served.
- The binary Redis client (`get_redis_bytes()`), since the app's client decodes every reply to text.

## 🔍 Findings

**1. Our clock and Redis's clock disagreed: every cache entry expired as it was written.**
The first version used `EXPIREAT next_update_at`. The tests freeze our clock at 2026-12-13, Redis's clock said 2026-12-15, so every key was already in the past. Symptom: zero cache hits and 100 queries for 100 concurrent requests (single flight "worked", then each waiter found nothing). `EXPIRE` with seconds computed on our clock fixed it. Production clocks drift less, but the rule stands: one deadline, one clock.

**2. Coinbase's candles endpoint is slow on its side, so the first run was 6 times too slow.**
Live: 79 calls in the 90 s budget, about 1.1 s each from our side, 2–4 s measured with curl. One coin at a time, the first run's ~460 calls would have needed six worker runs (30 minutes) with charts half-filled meanwhile. Fixed: four coins at a time (`candle_sync_concurrency`), each with its own session. The shared rate budget still caps the rate. Second live run: **the whole first run in 79 s** (458 calls, 38,880 minutes, 81,810 hours and days; Bitcoin's days back to 2015-07-20).

**3. Two syncs ran at once, and both failed.**
The second live run started the worker with empty candle tables. The startup sync was still fetching history when the cron sync of the next 5-minute mark started. Both created the same bookmarks, and both runs died on `pk_candle_sync`, saving nothing. (In the first run the startup sync had happened to finish before the cron's minute came.) arq makes each cron run unique, but the startup run is a different job. Three fixes, each with a test and a mutant:
- **one sync at a time:** a session-level advisory lock (7502) held on its own connection for the run; a second run skips ("another sync is running"); a dead worker's lock goes with its connection;
- **bookmarks created with `INSERT … ON CONFLICT DO NOTHING`**, then read: two writers get the same row;
- **a database error is one coin's error**, like an HTTP error: before this, an exception escaping `gather()` abandoned the other coins' tasks half-way.

**4. The ingester's minutes are almost exactly the exchange's.**
Before each 5-minute sync, the second live run saved the ingester's own minutes; afterwards it compared them with the exchange's final ones (283 minutes, 27 coins):

| | Identical | Worst difference |
| --- | --- | --- |
| close | 283 / 283 (100 %) | 0 |
| high | 282 / 283 | 0.08 bp |
| low | 270 / 283 (95 %) | 11 bp |
| open | 265 / 283 (94 %) | 10 bp |
| volume (ours ÷ theirs) | median 100 % | 10 % (a minute the ingester joined half-way) |

The sync's own count agrees: after the start-up minutes (20 corrected), every steady-state run reported **0 corrected**, ~118 confirmed. The ticker channel's batching costs an occasional first or lowest trade of a minute, never the last one. So the provisional minutes are good enough to show at once, and the exchange's version replaces them within 5 minutes anyway.

**5. "Filled" counted minutes in which nothing traded.**
Each steady-state sync still "filled" ~16 minutes we didn't have. All of them had volume 0: Coinbase returns a flat candle for a minute with no trade (5,572 of them after the first run, every one with open = high = low = close). There was no trade, so there was nothing to miss. Counted as gaps, they made a healthy ingester look broken, and "filled" useless as a health signal. Now they count as **quiet** (still written, so the chart stays continuous), and the API contract says a quiet bucket may be a flat point with volume "0".

**6. A frozen fallback price became a February candle (and a February partition).**
CoinGecko still reports MATIC's last price from February (the coin was renamed POL). The ingester accepted it as MATIC's quote (correct: it's the last price there is) and the builder put it in a minute of February 3rd, so the partition guard created `candles_1m_20260203` and `…04`. Fixed: a price more than an hour old on arrival doesn't become a candle (`CANDLE_MAX_AGE`, counted in `candles_too_old`). History comes from the exchanges, not from late news. The daily maintenance drops the two old partitions by itself.

**7. ALL's last bucket could be two weeks old.**
With buckets aligned on a fixed origin (2001-01-01), BTC's ALL chart (14-day buckets) ended on 2026-12-14's 14-day mark and showed the last point two weeks back, while 1Y ended yesterday. Fixed: ALL's buckets end at yesterday's midnight (`origin = end`), so every range is as fresh as its bucket allows. The cost: every ALL bucket shifts by a day each day, which is when the chart is rebuilt anyway.

**8. Coinbase's own "24 h" is 23 to 24 hours, in hourly steps.**
Live, at 18:08 UTC: our BTC change was −1.77 %, Coinbase's `/stats` said −2.26 %. Our minutes match Coinbase's REST candles to the cent, and the close of the minute that ended 24 h before (46,537.66) gives −1.84 % (ours refreshes its reference every 60 s). Coinbase's `open` (46,679.82) is the open of its HOURLY candle at 19:00 the day before: the first whole hour inside the window. So the exchange's figure covers 23 to 24 hours and jumps once an hour, while ours is to the minute and the same for every source. Neither is wrong; ours is the one we can explain, and the apps show it.

**9. asyncpg wants `timedelta` for intervals.**
`CAST(:width AS interval)` with the text `'1 hour'` fails ("invalid input for query argument"): asyncpg encodes parameters by their declared type, not by parsing text. Pass `timedelta`.

**10. `ATTACH PARTITION` needs the constraints copied.**
A table made with `LIKE candles_1m` alone is refused ("child table is missing constraint ohlc_consistent"). `INCLUDING DEFAULTS INCLUDING CONSTRAINTS` matches the parent.

**11. The numbers, at full size (`scripts/measure_candles.py`, 680k minutes, 280k hours, 117k days):**

| Range | Build (PostgreSQL) p50 / p99 | Cached (Redis) p50 / p99 | Body / gzip |
| --- | --- | --- | --- |
| LIVE | 2.1 / 12.5 ms | 0.19 / 0.72 ms | 9.6 / 2.5 KB |
| 1D | 9.2 / 29.1 ms | 0.34 / 0.63 ms | 45.3 / 12.8 KB |
| 7D | 4.4 / 11.3 ms | 0.28 / 0.86 ms | 26.2 / 6.4 KB |
| 1M | 5.8 / 18.6 ms | 0.25 / 0.91 ms | 28.1 / 8.1 KB |
| 1Y | 7.1 / 26.3 ms | 0.32 / 0.75 ms | 56.7 / 13.9 KB |
| ALL | 10.5 / 20.1 ms | 0.36 / 0.76 ms | 40.9 / 11.2 KB |

- Pruning: the 1D query opens **2 of 18** minute partitions.
- The builder: **1.1 µs per price** in memory; the leader's write of 32 open minutes: **4.2 ms p50**, 12.2 ms p99, every 5 s.
- The every-minute roll-up (3 hours + 2 days, all coins): **19 ms p50**, 39 ms p99.
- On disk: 126 MB of minutes (14 days), 45 MB of hours per year, 19 MB of days for 10 years: the minutes are the only table that needs a retention.

**12. The live run (16 minutes, the real market, empty candle tables at the start):**
- the first run: 79 s, 458 Coinbase calls; the 5 CoinGecko-only coins needed 3 runs (keyless CoinGecko answered 429 to the burst; each coin is retried at the next run, and done by 15 minutes in; a Demo key would do it in one);
- steady-state syncs: 28–30 calls, 24–29 s, every 5 minutes;
- charts over HTTP: built 6–18 ms, cached 1.1–1.7 ms, `304` 1.1 ms, gzip 1.9 KB (LIVE) to 11.9 KB (1Y); `max-age` 28 s for LIVE (its next minute), 60 s for the others;
- CPU over the 16 minutes: the ingester 2.4 % of a core (1.9 % in Phase 3: candles cost about half a percent), the worker 1.7 % including the first run;
- every process stopped on SIGTERM; the daily maintenance dropped the two February partitions of finding 6 by itself.

## 🧠 Backend Concepts Demonstrated

- **Mergeable summaries (a semilattice):** partial candles merge in any order to the same result, so repeated writes, takeovers and late ticks are all safe. Proven with a Hypothesis property test.
- **Upsert with a merge rule in SQL:** `ON CONFLICT DO UPDATE SET open = CASE …, high = GREATEST(…)`, plus a `WHERE` that protects final rows.
- **Provisional vs authoritative data:** our minutes are shown at once and replaced by the exchange's within 5 minutes; a flag makes the authoritative version stick.
- **Declarative partitioning:** daily range partitions, pruning, retention by DETACH + DROP, partitions created ahead and checked on the write path, CREATE + ATTACH under an advisory lock.
- **Idempotent roll-ups:** recompute a window instead of incrementing; `IS DISTINCT FROM` for "changed only"; `RETURNING` for what to invalidate.
- **Resumable backfill:** one run at a time (an advisory lock), bookmarks per page, a time budget per run, bounded concurrency, a rate budget shared through Redis, 429 back-off shared by every process.
- **Time-bucketed caching:** cache until the next bucket closes, tell the client when (`nextUpdateAt`, `max-age`), invalidate the past with generations instead of key deletion.
- **Single flight (request coalescing):** one build per key per process, waiters re-check.
- **One clock:** never compare a deadline computed on one machine with another machine's clock.

## 🔄 Data Flow

```
Coinbase WebSocket ─ tick ─► MarketState (accepted, not a repeat, not old)
                                 │ ├──► Redis snapshot + batch (Phase 2–4, unchanged)
                                 │ └──► CandleBuilder (open minutes in memory)
                                 ▼ every 5 s, on the leader's connection
                     PartitionGuard.ensure ─► save_candles: ONE upsert (merge rule, never a final row)
                                 ▼
                         candles_1m (daily partitions, provisional)
                                 ▲ every 5 min: Coinbase REST /candles ─► final = true (filled / corrected / confirmed)
                                 │ first run: hours 31 days, days since listing; CoinGecko for the rest
                                 ▼ every minute (second 10)
                   rollup: candles_1h (3 hours) ─► candles_1d (2 days) ─► INCR generations of changed coins
                                 ▼ hourly
                         coins.sparkline (from 168 hours)

Phone ─ GET /chart?range=1D ─► Redis ct:chart:bitcoin:1D (valid: now < next AND generation matches)
                                  │ hit: body or gzip, ETag / 304, max-age ≤ 60
                                  └ miss: lock per key ─► date_bin GROUP BY ─► store, EXPIRE seconds
Leader, every 60 s: candles_1m at now − 24 h ─► reference ─► change24hPct on every quote
```

## 📁 Important Files

| File | Why it matters |
| --- | --- |
| `app/market/candles.py` | every rule, pure: buckets, merge, formats, ranges, windows |
| `app/ingester/candle_store.py` | the leader's upsert, the 24 h reference, the partition guard |
| `app/ingester/engine.py` | where candles are written after quotes, and put back on failure |
| `app/market/state.py` | which prices become candles; the 24 h change from the reference |
| `app/services/candle_partitions.py` | create ahead, drop after 14 days |
| `app/services/candle_sync.py` | the exchange's minutes, first-run history, roll-ups, sparklines, generations |
| `app/services/chart_service.py` | the chart query, the cache, single flight |
| `app/integrations/coinbase.py` | `CoinbaseCandles`: pages of 300, `end` inclusive, the shared rate budget |
| `app/worker/__init__.py` | the four new jobs and their schedule |
| `alembic/versions/2026_12_15_2241-…_candles_and_chart_history.py` | the tables |
| `scripts/measure_candles.py` | the numbers above |
| `tests/test_candles.py`, `test_candle_store.py`, `test_candle_sync.py`, `test_charts.py` | 41 tests (302 in all); a mutation check broke 32 rules one at a time and every one was caught |

## 🧩 Important Classes

- **`PartialCandle`**: one minute in progress, and the merge rule.
- **`CandleBuilder`**: the leader's open minutes; `take` / `put_back`.
- **`ExchangeCandle`**: a finished candle from an exchange, any resolution.
- **`ChartRange` / `ChartWindow`**: what a range means, and the exact window for now.
- **`PartitionGuard`**: "this day has a partition" before the leader writes it.
- **`CoinbaseCandles`**: Coinbase's REST candles behind the shared rate budget.
- **`SyncReport`**: what a sync did: calls, filled / quiet / corrected / confirmed, skipped, history rows, changed coins per table, errors, out of time.
- **`ChartService`**: cache read, build, cache write.
- **`MinuteCandle`, `HourCandle`, `DayCandle`, `CandleSync`**: the tables.

## 🎤 Interview Notes

- **"How do you store tick data for charts?"** Not ticks: one-minute candles, built in memory and upserted every few seconds (one statement for every coin, whatever the trade rate). Minutes in daily partitions with a retention; hours and days rolled up and kept. Charts read the coarsest table that gives enough points.
- **"What happens with late or duplicate ticks?"** They merge. Open and close are chosen by time, not by arrival, so any order of partial writes gives the same candle. A minute already confirmed by the exchange is never touched again.
- **"Why partition by day?"** Pruning (a 24-hour chart opens 2 partitions out of 18) and free deletes (DROP TABLE instead of DELETE + VACUUM). The trap is a missing partition: create ahead, and check on the write path.
- **"How do you cache data that changes every minute?"** It doesn't: a closed bucket never changes, except when the past is corrected. Cache until the next bucket closes, and bump a generation when the past changes.
- **"How do you backfill from a rate-limited API?"** Bookmarks per page, a time budget per run, a shared token bucket, back off together on 429, and measure the upstream's latency (ours was 2–4 s per call, so concurrency, not rate, was the limit).
- **"Where does your 24 h change come from?"** Our own price 24 hours ago, so every source gives the same answer.

## ✅ Learning Checklist

- [ ] I can explain why `open_at` and `close_at` exist and what goes wrong without them.
- [ ] I can write an upsert that merges instead of overwriting.
- [ ] I can create, attach and drop a partition, and explain what happens on an INSERT with no partition.
- [ ] I can read an EXPLAIN and say which partitions it opens.
- [ ] I can explain why the roll-up recomputes instead of adding.
- [ ] I can explain why the ingester's minutes get replaced, and what "corrected" and "quiet" mean.
- [ ] I can explain why two syncs must not overlap, and the two halves of the fix.
- [ ] I can say when a chart's cache entry becomes invalid, in two ways.
- [ ] I can explain what `nextUpdateAt` tells the phone and how the phone uses it.
- [ ] I can explain why `EXPIREAT` broke in the tests and why `EXPIRE` didn't.

## 🔮 Future Improvements

- **A continuous aggregate** (TimescaleDB) would replace the roll-up job and the partitions; plain PostgreSQL keeps the mechanics visible here.
- **5-minute and 15-minute tables** if 1D charts get heavy traffic: today 1D groups 1,440 minutes per request (9 ms), which the cache absorbs.
- **Other quote currencies** (EUR): candles are USD; a currency column, or conversion at read time.
- **Volume in USD** alongside volume in coins, for the apps' market-cap style views.
- **The cache warmed** for the top coins when a bucket closes, instead of on the first request.
- **A gap report** in `/ready` or the metrics: minutes filled by the sync per hour, as an ingester health signal.
- **Delisted coins:** history is kept and served; nothing syncs it any more. A `delisted_at` could close the chart's range.
