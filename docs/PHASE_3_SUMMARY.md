# Phase 3 Summary: Real Market Data

## 🎯 Phase Goal

Replace the pretend market with the real one, without the pipeline changing shape:
- `CoinbaseFeed`: Coinbase's public WebSocket, with heartbeats, a silence watchdog, jittered reconnects, resubscribe, out-of-order and missed-trade handling, exchange time vs received time;
- `coin_sources` built from Coinbase's product list; coins it doesn't trade come from CoinGecko's `PollingFeed`; every quote says its `source` and goes `stale` when it's too old;
- a worker that refreshes the catalogue from CoinGecko every 5 minutes, with a shared rate-limit budget, `429` + `Retry-After`, the last good data kept and renames followed without changing ids;
- a bad-tick filter: a jump far outside the coin's normal move must be confirmed;
- tests that never touch the internet (a recording, a fake exchange, recorded CoinGecko answers) and one opt-in live test.

## 🧱 What Was Implemented

**The feeds (`app/market/`):**
- `coinbase_feed.py`: `CoinbaseFeed`, one connection for every mapped product (closing waits at most 1 s for the exchange's answer):
  - subscribes to `ticker` + `heartbeat` at once (Coinbase closes connections that don't subscribe within 5 s);
  - a watchdog closes a connection that says nothing for 5 s (heartbeats come every second);
  - reconnects with full-jitter exponential backoff (0.5 s base, 30 s cap), with the attempt count reset after 10 s of health;
  - drops a ticker whose per-product sequence is at or below the last one (a duplicate or late message);
  - turns a heartbeat naming the trade we have into a REPEAT tick (`Tick.is_repeat`): "the price still stands, as of now";
  - treats a heartbeat naming a NEWER trade as a missed message, and fetches that product's last trade from REST (at most once per product every 30 s);
  - reports products Coinbase refuses (delisted) without losing the rest of the subscription;
  - prices go straight from Coinbase's text to `Decimal`, and the CA certificates come from certifi (`tls_context()`).
- `polling_feed.py`: `PollingFeed`:
  - one `/simple/price` call every 60 s for EVERY followed coin, on a fixed schedule;
  - the tick's time is CoinGecko's `last_updated_at`, the 24 h open is derived from its 24 h change, and the price is rounded to 8 significant digits;
  - a failed call skips the round, logged once per outage.
- `combined_feed.py`: `CombinedFeed`: several feeds as one stream (one task each, a bounded queue, a fast path, and a crashing feed stops it loudly).
- `sources.py`: `plan_sources()` (pure):
  - Coinbase USD products that are `online`, not `trading_disabled`, not `cancel_only`, matched by the coin's CURRENT symbol;
  - CoinGecko for every coin.
- `freshness.py`: one staleness rule, used by the leader and the API: 60 s for `coinbase` (and others), 180 s for `coingecko`.
- `state.py`: `MarketState` learned five rules:
  1. **Primary and fallback:** a tick from another source than the coin's primary is used only while the primary's price is stale.
  2. **Repeats** refresh a price we hold and never move one.
  3. **The bad-tick filter:** a move above `max(5 %, 50 × the coin's typical move)` against a fresh price is HELD. The next real tick confirms it (the held tick is applied) or drops it. A fallback's tick can confirm.
  4. **An unchanged quote is re-sent every 15 s**, so its `updatedAt` reaches readers and "stale" only means "we don't know".
  5. **No ticks from the future** (more than 30 s ahead).
  6. **A real price always replaces a pretend one** (`seed`, `simulated`), whatever the times; PostgreSQL's upsert follows the same rule (live check).
  7. **The primary's heartbeat takes a coin back from a fallback**, judged like a trade (live check).

  Also new: a source change is always sent.

**The outside world (`app/integrations/`):**
- `http.py`: one way to build an HTTP client (User-Agent `cryptotracker-api/0.3`, 10 s timeout).
- `rate_limit.py`: `SharedBucket`:
  - a token bucket in Redis (a Lua script on Redis's own clock), shared by the worker and the ingester;
  - `block()` after a 429 stops every process;
  - fails open when Redis is down.
- `coingecko.py`: `CoinGeckoClient` (`markets`, `simple_prices`):
  - the body is parsed with `parse_float=Decimal`;
  - the Demo key goes in the `x-cg-demo-api-key` header, never in the URL;
  - a 429 raises `RateLimited` with `Retry-After` (seconds or an HTTP date, else 60 s); every other failure raises `CoinGeckoError`.
- `coinbase.py`: `fetch_products`, `fetch_ticker`.

**The worker (`app/worker/`, `python -m app.worker`, arq 0.28):**
- `refresh_catalogue_job`: every 5 min and at start (`app/services/catalogue_refresh.py`):
  - all our coins in one `/coins/markets` call;
  - symbol, name, rank, amounts, sparkline and `market_data_at`;
  - a null keeps the last good value except where null is the truth (rank, total supply);
  - a failed call changes nothing;
  - a rename enqueues the sources refresh at once.
- `refresh_sources_job`: every 30 min and at start (`app/services/sources_refresh.py`):
  - Coinbase's products become `coin_sources` rows (added, changed, removed);
  - an `enabled = false` set by a human is never undone.

**The ingester:**
- `load_catalogue` also reads each coin's enabled sources.
- `feeds.py` builds simulated or live (Coinbase + CoinGecko) feeds. `LiveClients` keeps the HTTP pools for the process's lifetime.
- `MarketEngine` has a fifth task, which re-reads the catalogue and sources every 60 s. If the coins or sources changed (not the sparklines), the market state learns the new primaries and `consume` swaps the feeds in place, with no restart. The minute log line adds the new counters and each feed's summary.

**Data:** migration `6aa58fcc4177`:
- `coin_sources` (coin, venue, product id, priority, enabled, updated_at);
- `coins.market_data_at`.

**API:**
- Every quote has `"stale": true|false`.
- Documents remember `fresh_until`, so a list turns stale with time alone, without a new batch.
- `QuoteResponse.stale` is documented in `/openapi.json`.
- The contract fixtures were regenerated: one `"stale": false` per quote, nothing else.

**Settings:** `MARKET_FEED=live`, `COINGECKO_API_KEY` (optional), the Coinbase URLs, `coinbase_silence_seconds`, reconnect bounds, `coingecko_calls_per_minute` (10), `poll_interval_seconds` (60), `catalogue_refresh_minutes` (5), `catalogue_check_seconds` (60), and the two stale limits.

**Tests:** 231 (Phase 2 ended at 174), + 3 opt-in live tests, none of the 231 touching the internet:

| File | Tests |
| --- | --- |
| test_coinbase_feed.py | 15: the real 10 s recording replayed (435 messages, 26 products, no gap); a fake exchange that drops, goes silent, loses a trade, isn't there, sends garbage; a raw-TCP dead peer that never answers a close; a refetched trade older than ours |
| test_coingecko.py | 12: exact Decimals, the key only in a header, a 429 blocking another process, the shared budget, the poller, CombinedFeed |
| test_catalogue_refresh.py | 10: rename by id, null rules (a broken amount keeps the last good one), a failure changes nothing, sources follow a rename and a delisting, a human's "off" sticks, the jobs |
| test_live_market.py | 4: the engine with both fakes: prices flow, CoinGecko takes over and gives back, a new source goes live without a restart, quotes saved with their source |
| test_market_state.py | 22 (+13): fallback, repeats, re-sends, jumps held / dropped / confirmed (by the fallback too), wild coins, the future, a source change, real beats pretend, the primary's heartbeat taking a coin back |
| test_market_live.py | 13 (+2): stale per source; a cached list turning stale with time |
| test_engine.py | 15 (+1): a saved pretend price replaced by an older real one |
| test_live_upstreams.py | 3, only with `LIVE_TESTS=1` (they pass: the real services match the fakes) |

**Mutation check: 64 of 64 caught.** Phase 2's 25 rules again, 35 Phase 3 rules, and the 4 rules the live check added. Each rule was broken on purpose, and at least one test had to fail.
- **Five survived at first.** One was a missing test: no CoinGecko answer had a null amount. The other four were tests that Phase 3 had quietly stopped testing:
  - the API tests reload the catalogue on every request, which hid the time-based `stale` rule;
  - the new jump filter held a test's "68000 → 1" tick, so the never-back-in-time save was never tried;
  - no test changed only the source;
  - no test refetched a trade older than ours.

  Each got a test, and the rerun caught all five.
- **The combined-feed crash test had no time limit.** With its rule broken, it waited forever instead of failing, which stalled the mutation run for over an hour, twice. It now fails within 2 s.

**Measured live** (2026-12-15: `scripts/measure_feed.py --seconds 60`, one live ingester, 27 Coinbase products + 5 polled coins, Redis database 1):

| What | Result |
| --- | --- |
| Coinbase trade → a subscriber of the batch channel | **p50 225 ms, p90 349 ms, p99 887 ms** (260 trades). About 105 ms is Coinbase → us (measured raw on 2026-12-14), the rest is our 250 ms batching |
| A quiet coin's re-send → a subscriber | p50 250 ms; every ~15 s per quiet coin, as designed |
| Batches | 2.7–3.4 a second (only when something moved) |
| Ingester CPU on the real market | **1.9 % of one core** (≈ 50 messages/s in) |
| Graceful stop (SIGTERM → exit) | **0.36–0.49 s** (10 s before the close-timeout fix) |
| CoinGecko calls | 1 a minute from the ingester + 1 per 5 min from the worker = **72 an hour**, keyless, never refused |
| Coins by source at the end | 27 `coinbase`, 4 `coingecko` fresh (USDC, TRX, LEO, DAI), 1 `coingecko` stale (MATIC) |
| Worker, first run on the dev database | 26 coins mapped, then RNDR → RENDER found, sources refreshed at once, 27 mapped; 4 jobs, 0 failed |
| The API afterwards | `/ready`: market `live`; RENDER from Coinbase; MATIC rank null, `stale: true` |

## 🔍 Findings

1. **Coinbase's first ticker is old, by design.** Right after subscribing, Coinbase sends every product's LAST trade, so its time can be a minute old (lag "p99 47 s" in the raw recording). Excluding those, a trade reaches us in ~105 ms (p50), ~320 ms (p99). Any lag metric (Phase 8) must skip the first ticker per product per connection.
2. **Quiet coins would have looked broken.** Shiba Inu traded once in 30 s, VET twice. Staleness by "time since the last trade" would grey out a third of the market. Coinbase's heartbeat (`last_trade_id` every second) proves a quiet price is current. That became the repeat tick, plus the 15 s re-send so the proof reaches Redis and phones.
3. **A confirmed jump kept the wrong source's price** (found by the live-market test). Coinbase's jump confirmed by CoinGecko's poll applied CoinGecko's tick. Coinbase's heartbeats repeat ITS price, which we no longer held, so a quiet coin would have stayed on the fallback until its next trade. Now the held tick is applied and the confirming one is judged as usual. A fallback's opinion can also confirm even when its price isn't used. A unit test pins both.
4. **The catalogue has drifted from the apps' seed.**
   - Render's symbol is RENDER now (RNDR-USD is delisted, RENDER-USD trades), and the first refresh moved Render from polled to live by itself.
   - MATIC "migrated to POL": CoinGecko's data has been frozen since 2026-02-03 (rank null, market cap 0). Its quote shows `stale: true`, which is honest. **Delisting it (`is_listed = false`) is your decision**, not automated.
   - Coinbase has no USDC-USD (it treats USDC as dollars), and TRX and LEO aren't on Coinbase. DAI-USD is delisted.
5. **Coinbase refuses only the bad product.** A delisted product in a subscription gets one `error` per channel, and the rest of the subscription works, so a stale mapping can't take the feed down. The feed logs the refusal.
6. **CoinGecko sends prices as JSON floats**, e.g. `3.210821887336593e-06`. Parsed with `parse_float=Decimal`, nothing passes through float. Polled prices keep 8 significant digits (the rest is float noise). Its answers are cached for 60 s (`s-maxage=60`), so polling more often than every 60 s would only return the same numbers.
7. **python.org's macOS Python has no CA certificates of its own**, so the first live connection failed with `CERTIFICATE_VERIFY_FAILED`. The feed now uses certifi's bundle explicitly (httpx already did), which works the same on every machine and in Docker (Phase 8).
8. **arq 0.28 calls a deprecated close() on redis-py 5.** It's only a DeprecationWarning, and it works on Python 3.15.
9. **A pretend price refused the real one, forever** (found by the live check). The dev Redis still had Phase 2's *simulated* MATIC price, dated December. CoinGecko's real MATIC data stopped in February, so "never go back in time" refused it as older, on every poll. A fresh install would do the same with the seed's prices. Fix: a real price always replaces a pretend one (`seed`, `simulated`), whatever the times, in `MarketState` and in the PostgreSQL upsert. A pretend price also isn't protected by the jump filter: the seed's numbers can be months away from today's market.
10. **Every close of a dead connection waited 10 s** (found by the live check). The `websockets` library waits 10 s by default for the server to answer our close frame, and a dead peer never answers. That added 10 s to every reconnect after the watchdog fired (5 s of silence became 15 s without prices), and to every shutdown (an ingester took 10 s to stop). Fix: `close_timeout=1`. The test is a raw-TCP "dead peer" that accepts the handshake and then never says another word; the library's own server always answers a close, so the existing fake exchange couldn't show this.
11. **A quiet coin could stay on the fallback for minutes** (found by the live check). At start-up, CoinGecko took coins whose saved Coinbase price was stale. Coinbase's snapshot ticker for a quiet coin was older, so it was refused. Then every heartbeat repeated a price we didn't hold, so it was refused too: 3 of 27 Coinbase coins stayed on CoinGecko for the whole run. Fix: the primary's heartbeat, while a fallback holds the coin, is judged like a trade, jump filter included. The next run had all 27 on Coinbase, "11 taken back by a primary's heartbeat".
12. **Our first measurement lied** (found by the live check). The script subscribed before starting the ingester, so the start-up batches (the inherited quotes, the minutes-old snapshot tickers) sat in the buffer and were timed when *read*: "p99 71 s". Dumping every batch with `--dump` showed it. Listening only from the window's start gives the honest p99 of 887 ms. The lesson for Phase 8's lag metric: measure at publish time, and skip each connection's snapshot.

## 🧠 Backend Concepts Demonstrated

1. **A resilient WebSocket client:** subscribe on connect, an application-level watchdog, full-jitter exponential backoff with a health reset, resubscribe and resync on every reconnect.
2. **Ordering vs completeness:** sequence numbers catch duplicates and late messages; heartbeats with `last_trade_id` catch lost ones; REST fills the hole.
3. **Liveness vs activity:** a heartbeat ("no trade since") keeps a quiet value fresh without changing it.
4. **Primary / fallback with automatic failover and failback**, at no extra upstream cost.
5. **Outlier filtering with confirmation**, adaptive per coin, cross-source confirmation, and protection only for fresh data.
6. **A distributed token bucket** (Lua on Redis's clock), a shared 429 back-off, and failing open.
7. **Exact parsing at the boundary:** `parse_float=Decimal`, significant-digit rounding, per-field null semantics.
8. **Stable identity under renames:** ids forever, symbols as data, mappings recomputed from the current symbol, a human override that sticks.
9. **Hot reconfiguration:** feeds rebuilt in place when the catalogue changes, driven by a fingerprint that ignores irrelevant changes.
10. **Time-dependent caching:** a document valid until its first quote turns stale.
11. **Testing network code without the network:** recordings, a misbehaving fake server, mock transports, and one opt-in live test.

## 🔄 Data Flow

**A Bitcoin trade:**
1. Coinbase sends `ticker {price "46683.95", open_24h, time, trade_id, sequence}`.
2. `CoinbaseFeed.handle`: is the sequence newer? Then it becomes a `Tick(coinbase)`.
3. `CombinedFeed`'s queue passes it on.
4. `MarketState.apply`: known, positive, not from the future, newer, primary, not a jump. It's stored and marked.
5. Within 250 ms the Lua batch goes to Redis and the channel. Within 5 s it's upserted into `quotes_latest`.
6. The API's next request sees the new seq and builds the document once, with `"source": "coinbase", "stale": false`.

**A quiet coin:** every second, `heartbeat {last_trade_id = ours}` becomes a repeat tick, which only moves the time. Every 15 s the quote is re-sent, so phones see it's current.

**Coinbase goes quiet:**
1. 5 s of silence: the watchdog closes the connection, and the feed reconnects with backoff, again and again.
2. 60 s after Coinbase's last word, CoinGecko's next poll is accepted (the source becomes `coingecko`).
3. Coinbase is back: its snapshot ticker takes the coin back, or, when that ticker is older than CoinGecko's price (a quiet coin), its first heartbeat does.

**Render's rename:**
1. The worker's catalogue refresh sets symbol RNDR → RENDER (same id) and enqueues the sources refresh.
2. `render-token` gets `coinbase RENDER-USD` (priority 1).
3. Within 60 s the leader notices the new fingerprint and rebuilds the feeds, subscribing to 27 products.
4. Render's price now comes from live trades.

## 📁 Important Files

| File | What |
| --- | --- |
| `app/market/coinbase_feed.py` | the WebSocket client: every resilience rule, explained |
| `app/market/state.py` | primary/fallback, repeats, the bad-tick filter, 15 s re-sends |
| `app/market/polling_feed.py` | CoinGecko every 60 s, CoinGecko's time, 8 digits |
| `app/market/freshness.py` | the one staleness rule |
| `app/market/sources.py` | the mapping rule and the 32 coins' result |
| `app/integrations/rate_limit.py` | the shared token bucket |
| `app/integrations/coingecko.py` | exact parsing, 429 handling, the key in a header |
| `app/services/catalogue_refresh.py` | renames by id, null rules, last good data |
| `app/worker/__init__.py` | the jobs and their schedule |
| `app/ingester/engine.py` | the catalogue check and feeds rebuilt in place |
| `tests/test_coinbase_feed.py` | the fake exchange |
| `scripts/measure_feed.py` | the live measurements |

## 🧩 Important Classes

- **`CoinbaseFeed`, `ProductState`, `SilentConnection`:** the exchange.
- **`PollingFeed`, `CombinedFeed`:** CoinGecko, and several feeds as one.
- **`PlannedSource`, `CoinSource` (model):** who gives which price.
- **`MarketState`** (new rules): what a tick may do.
- **`SharedBucket`, `CoinGeckoClient`, `RateLimited`, `CoinGeckoError`:** the upstream boundary.
- **`CatalogueReport`, `SourcesReport`, `WorkerSettings`:** the worker.
- **`LiveClients`:** the HTTP pools the ingester keeps.

## 🎤 Interview Notes

- **"How do you keep a WebSocket feed alive?"**
  - Subscribe immediately. Watch for silence at the application level (heartbeats every second; 5 s of nothing = dead), because TCP keepalive notices too late.
  - Reconnect with full-jitter exponential backoff, reset only after the connection proved healthy.
  - Treat every reconnect as a fresh start: resubscribe, and take the snapshot the exchange sends.
- **"How do you detect lost messages?"**
  - Sequence numbers catch duplicates and reordering.
  - For loss, compare the heartbeat's `last_trade_id` with the last trade we saw. If it's ahead, fetch the last trade over REST, rate-limited.
- **"What if your price source goes down?"**
  - Every coin has a primary and a fallback. The fallback is already being polled (one call covers every coin), so failover after 60 s and failback on the primary's first tick are automatic and cost nothing extra.
  - The `stale` flag tells phones when even the fallback is old.
- **"How do you stop a bad tick from triggering alerts?"**
  - Hold any move bigger than `max(5 %, 50×` the coin's typical move) and let the next real price confirm or reject it. A repeat can't confirm; another source can.
  - Only protect fresh prices: after a gap, anything is believable.
- **"Several processes share one API key. How do you rate-limit?"**
  - A token bucket in Redis, taken atomically by a Lua script on Redis's own clock. A 429 sets a shared block with `Retry-After`. It fails open, because the bucket is a guard, not the schedule.
- **"How do you handle a coin being renamed?"**
  - Ids never change. Ask the upstream by id, update the symbol, recompute the exchange mapping from the new symbol, and let a human override a wrong match permanently.
- **"How do you test this without the internet?"**
  - A recording of the real feed replayed through the parser.
  - A fake WebSocket server that misbehaves on purpose.
  - Mock HTTP transports.
  - One opt-in live test that checks the real formats haven't changed.

## ✅ Learning Checklist

- [ ] I can explain why a watchdog on silence is needed even though TCP is "connected".
- [ ] I can say why the backoff is random, and what resets it.
- [ ] I know why a ticker's sequence jump is not a gap, and what is.
- [ ] I can explain why a quiet coin isn't stale, and how the heartbeat and the 15 s re-send prove it.
- [ ] I can walk through Coinbase going quiet: when CoinGecko takes over, and what takes it back.
- [ ] I can explain why the held tick (not the confirming one) is applied when a jump is confirmed.
- [ ] I know why CoinGecko's JSON is parsed with `parse_float=Decimal`.
- [ ] I can explain why the rate-limit bucket lives in Redis and why it fails open.
- [ ] I can follow Render's rename from the catalogue refresh to live prices.
- [ ] I know why a cached document can change without a new batch.

## 🔮 Future Improvements

- **Phase 4:** the stream to the phones carries `stale` too, and a quote turning stale is pushed, not only noticed on the next request.
- **Phase 5:** candles from Coinbase trades (the ticker's `last_size` is the volume). The sparkline from our own hourly candles replaces CoinGecko's.
- **Phase 8:** feed lag as a metric (skipping each connection's snapshot tickers), reconnects, gaps, held/dropped jumps and stale coins as counters; chaos: silence the exchange, and check that CoinGecko takes over.
- A symbol-collision guard: compare a new mapping's first Coinbase price with CoinGecko's before enabling it.
- MATIC: decide on delisting (or map `polygon-ecosystem-token` as a new coin). Your call.
- More exchanges (Kraken) as a second live source, for coins Coinbase doesn't list.
