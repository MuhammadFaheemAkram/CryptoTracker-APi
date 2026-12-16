# Phase 8B Summary: Fuzzing, the Final Load Test, the Final Docs

> The last backend phase. 8A ran CryptoTracker like production and broke it on purpose; 8B attacks its inputs (REST and the stream) and measures what the whole system carries at once. Next: the apps (Android 7A/7B, iOS 7A/7B).

## 🎯 Phase Goal

- **Fuzz the REST API** from its own OpenAPI schema (Schemathesis): every operation, single requests and stateful sequences, never a 500, only documented answers.
- **Fuzz the stream protocol**, which Schemathesis can't do (a WebSocket is a conversation): random conversations checked against a model of the protocol, and many phones churning at once.
- **The final load test**: REST traffic at rising, scheduled rates through nginx *while* 4,000 phones hold the stream. Find the capacity, and find what limits it.
- **The final docs**: the request rules the fuzzing produced, the README, the roadmap.

## 🧱 What Was Implemented

**REST fuzzing:** `scripts/fuzz_api.py`, ported from FlagKit.
- **The setup.** It starts its own API on port 8017 against the test database, with rate limits off and Redis db 5. It seeds the 32 coins, today's candle partitions and a week of exchange rates. Then it creates one person, with a device, a starred coin, a purchase and an alert, through the API, plus a notification written directly.
- **Two passes:**
  - `single`: the examples, coverage and fuzzing phases. Every path id is pinned to a record that exists, so the fuzzer gets past the 404 to the interesting code.
  - `stateful`: Schemathesis follows the schema's links (create, then read, change, delete what was created), with nothing pinned (finding 5).
- `--with-nul` sends `\u0000` everywhere and checks only for 500s.
- `scripts/fuzz_baseline.json`: 11 rejections we read and accepted (the table below). Anything new fails the run.

**Stream fuzzing:** `tests/test_stream_fuzz.py`, Hypothesis, in the normal suite.
1. **The parser:** any text must become a message or a *documented* error code. A second test checks that the parser and a model written from `STREAM_PROTOCOL.md` agree on every generated subscribe.
2. **One real connection, model-based:** up to 25 random messages (valid and broken subscribes, pings with odd ids, good and bad tokens, garbage text, binary frames). The model predicts the exact answer to each one; a ping with a unique id after every message marks where its answer ends. The connection must survive, and a final subscribe must still deliver exactly its coins.
3. **Many connections:** up to 12 phones change their subscriptions concurrently, then one batch moves every coin. Each phone must get exactly its own coins. After everyone leaves, the hub's indexes (by coin, "all", by address, by person) must be empty.
- `STREAM_FUZZ_EXAMPLES=2000` fuzzes harder (60 by default).

**The load test:** `scripts/load_final.py`, run inside the Compose network.
- **People:** 400 of them, created directly in the database with tokens minted from the stack's secret (logging 400 people in would hit the login limit for an hour). Each gets 5 stars, 3 purchases and 2 alerts through the API.
- **What they do:** the apps' screens, weighted by how often each opens.
- **Open loop.** Requests are scheduled at a fixed rate, and latency counts from when each one *should* have left. The generator also reports its own lateness and the worst latency of every second.
- **Steps** stop at 1% errors or a p99 over 1 s.

**Production changes from what the load test found:** `app/core/gc_tuning.py` (freeze the startup heap, a young generation of 20,000; on in Compose) and the `ct_gc_pause_seconds` histogram, with a `GcPausesLong` alert (finding 7).

**Request rules:** `IsoInstant`, `IsoDay` and `BoolIn` (`app/schemas/common.py`), and a bounded `PercentIn`. Documented in API_CONTRACT's new "Rules for every request".

## 🔍 Findings

**1. A number was accepted as a moment, and stored for ever.**
- Pydantic's lax mode read `{"addedAt": 0}` (both imports) as 1 January 1970: the watchlist answered 200 with `"addedAt": "1970-01-01T00:00:00.000Z"`.
- `GET /v1/fx?date=0` answered 200 with the rates of 1970 (none), marked stale.
- The dangerous case Schemathesis implied: `"executedAt": 1765000000` is a real moment in December 2025, so a purchase would have been recorded then without any error.
- **Fix:** instants are ISO-8601 **text with a zone**, days `YYYY-MM-DD` text, switches `true`/`false` only (`"repeat": 1` and `"repeat": "true"` made repeating alerts). On the old code, 15 of the new tests fail.

**2. A 500 the fuzzer pointed at but couldn't reach.**
- The watchlist import's `addedAt` was a plain `datetime`, so `"2026-12-01T10:00:00"` (no zone) arrived naive, and `added_at > now` raised `TypeError: can't compare offset-naive and offset-aware datetimes`.
- Schemathesis never sends that: a `date-time` in JSON Schema always has a zone. Reading the code behind finding 1 found it. **Fuzzing points; you still read.**

**3. A 500 from a huge percentage.**
- `PATCH /v1/me/alerts/{id}` with `{"percent": 5.07e+27}`: rounding to 2 decimals needs 30 digits, more than `Decimal`'s 28, so `quantize()` raised `InvalidOperation`.
- Pydantic turns only `ValueError` into a 422; anything else is a 500. `POST` had the same path for `CHANGE_*` alerts.
- **Fix:** the bounds live in the type (`ge=0.01, le=1000`), so they're checked before any code runs, and they appear in the schema for the apps.

**4. The schema promised what the code refused.**
- `"percent": 0.001` was schema-valid ("greater than 0") but rounds to 0.00 and was refused. The stateful pass caught it.
- The honest bound is `minimum: 0.01`. Making the schema say what the code does is half of what fuzzing is for.

**5. The fuzz harness made its own false bug.**
- "Created resource not found": the stateful phase made a transaction, then PATCHed... our *pinned* fixture id, which the fuzzing phase had deleted earlier. The pin overrode the link.
- **Fix:** the stateful phase runs as its own pass, with nothing pinned.

**The accepted rejections** (`fuzz_baseline.json`): valid JSON that the business rules refuse, which JSON Schema can't express.

| Operation | Refused, and why that's right |
| --- | --- |
| `GET /v1/me/notifications`, `GET /v1/me/portfolio/transactions` | a cursor the API didn't give out (cursors are opaque) |
| `POST` / `PATCH /v1/me/alerts` | the kind doesn't match the target (`CHANGE_UP` with a price; `PRICE_ABOVE` with a percent) |
| `POST` / `PATCH /v1/me/portfolio/transactions` | before 2010-07-01: there was no market |
| `POST /v1/me/portfolio/import` | an amount of `"0"` (a pattern can't say "positive") |
| `POST /v1/me/watchlist/{id}/move` | `afterCoinId` isn't in your watchlist |
| `PUT /v1/me/devices/{id}` | a time zone that isn't an IANA name |
| `POST /v1/auth/register` | an email at a reserved domain (`.test`, `.invalid`) |
| `GET /v1/fx` | a future date |

Final runs: 4,636 requests against the baseline, 0 failures; 2,630 requests with NUL, no 500. `ignored_auth`, which sends every private operation without a token, passed everywhere.

**6. The stream protocol held.**
- 2,000 random conversations and 500 concurrent churn rounds found **no server bug**: every answer was the documented one, no connection closed, the hub's indexes ended empty.
- The two failures on the way were the harness's own: the stream looks people up through its own session factory (pointed at the test database), and a repeated batch with *the same prices* rightly sends nothing.
- That the protocol survived is a result: Phase 4's single-sender session and synchronous hub were built for exactly this.

**7. Everything stalled at once, because of the garbage collector.**
- **The symptom.** With 4,000 phones held and 200 requests a second, the p50 was 7 ms but the p99 was 1.8 s, on *every* route, `/ready` included. The generator was on time (its p99 lateness was 4 ms), so the delay was in the server.
- **Narrowing it down:**
  - A probe hitting `/health` on each replica every 20 ms saw both stall for 150–726 ms every 10–15 s, within a second of each other.
  - The profiler (Python 3.15's sampling profiler, attached to the running replica) showed only ~12% CPU. So it wasn't load: something stopped the process.
  - `ct_gc_pause_seconds` (a `gc.callbacks` histogram, added for this) settled it. In 4 minutes, each replica ran 10–12 full collections, all over 100 ms (0.19–0.20 s on average). Under load, ~156,000 startup objects plus the live ones get walked on every full collection.
- **The fix, measured.** Four runs under the same load (4,000 phones; REST at 200/s, then 400/s, for 30 s each), changing only the GC settings:

| GC setting | p99 at 200/s | p99 at 400/s | Full collections per replica (75 s) | Each full collection | GC time per replica (75 s) | CPU per replica |
| --- | --- | --- | --- | --- | --- | --- |
| Python's default (2,000, nothing frozen) | 1,460 ms | 843 ms | 6.4 | 0.21–0.28 s | 3.9–4.9 s | 0.63 cores |
| startup heap frozen | 106 ms | 173 ms | 6.4 | 0.10 s | 2.6 s | 0.49 |
| **frozen + young generation 20,000** | **59 ms** | **61 ms** | **0** | – | **0.04–0.06 s** | **0.49** |
| frozen + young generation 60,000 | 124 ms | 150 ms | 0 | – | 0.03 s | 0.50 |

- **What each change did:**
  - **Freezing** (`gc.freeze()` once startup is done: 174,315 objects) halved each full pause and cut CPU by 22%: the collector had been walking objects that live as long as the process.
  - **A larger young generation** removed full collections altogether. A request's objects live a few milliseconds. With a threshold of 2,000, collections ran so often that they caught those objects mid-request and promoted them, where they counted towards the next full collection.
  - 60,000 was no better (within run-to-run noise), so the smaller change won.
  - Memory didn't move: 347–348 MB per replica in every setting.
- **Now the default in Compose**, for all three processes (`GC_FREEZE`, `GC_YOUNG_THRESHOLD`). It's off in development and the tests, so their behaviour stays Python's own. The `GcPausesLong` alert fires if the p99 of a collection passes 250 ms.

**8. Capacity: about 400 requests a second with 4,000 phones, and what limits it.**
- **The final run** (the GC tuned, a warm stack, 4,000 phones, 45 s per step):

| Step | Done | p50 | p99 | Errors | The generator's p99 lateness |
| --- | --- | --- | --- | --- | --- |
| 200/s | 200/s | 5.9 ms | 184 ms | 0 | 4.5 ms |
| 400/s | 400/s | 8.3 ms | 2,169 ms | 0 | 141 ms |
| 600/s | 373/s | 9.6 s | 45.8 s | 15% | 3.7 s |

- **The limit is one core per replica.** At 400/s, each API replica ran at 60–97% of a core. An asyncio process uses one core, so that's the knee: the last 10 s of the 400/s step queued up (the worst second reached 4.2 s), and the experiment's 400/s step, on a quieter market minute, stayed at a 61 ms p99. REST alone measured the same way earlier: a 261 ms p99 at 400/s, a collapse at 800/s.
- **Past ~450/s, this laptop measures itself.** At 600/s the Colima VM's 8 cores were 80–97% busy, and the generator, which shares them, sent 3.7 s late. Those numbers describe the test rig, not the server. A real capacity test runs the generator on another machine.
- **The cost of one request** is about 3 ms of CPU, including its share of the stream's work (from the CPU at 200/s and 400/s against the phones-only baseline). The profile's top entries at 400/s: `gzip.compress` 6.7%, JSON encoding 3.8%, the GC 2.6% (before the tuning), `utc_z_text` 2.5%.
- **The phones were never affected:** in every run, 4,000 of 4,000 stayed connected, 0 behind, 0 reconnects, 0 failed connects.
- **Scaling is horizontal.** More replicas (or uvicorn workers) multiply this; nothing is shared but PostgreSQL and Redis, which used 0.2–0.4 and 0.05 cores.

**9. A cold stack is slower.**
- The first final run started 80 s after recreating the API, the ingesters and the worker (a leader election, the worker's first jobs, empty chart caches and connection pools).
- Its 200/s step had a p99 of 1,250 ms, with no full collection in that window.
- The same step on the warm stack 3 minutes later: 184 ms.
- A load test must say how warm the system was. A deploy should warm up (or ramp traffic) before it takes full load.

**10. The measurement lied once: an orphaned load generator.**
- A killed experiment script left its `docker compose run` container running.
- For 15 minutes it kept sending load into the next experiment: 310/s done of 400 asked, 12% errors, the database pool exhausted.
- Every script now stops its generators on exit (a `trap`), and each run starts by checking for leftovers. The generator's own lateness, printed with every step, is the other guard.

**11. The market list almost never answers 304.**
- Only 5–22 of ~9,000 requests per step: its body includes live prices, so its ETag changes every 250 ms.
- The ETag still saves the work of a body when nothing moved (nights, the seed market). The real fix is in Future Improvements.

**12. Checks of the checks.**
- **Tests:** 588 (+ 3 opt-in live), 35 of them new. pyflakes is clean; no migration.
- **Mutation check: 24 of 26 caught, 2 equivalent.**
  - Four stream mutants survived the new fuzz but are caught by the Phase 4 and 7B suites (an empty token, naming unknown coins, `auth: null` signing out, the ping id's length).
  - Two gaps were real and are now covered. The holdings import was tested only with numbers, while a moment without a zone also got through a `str`-typed mutant. And the ping fuzz rarely crossed the 64-character line: Hypothesis prefers short text, and 10⁶³ has exactly 64 digits. Ids now sit around the line, and pings have their own parser-vs-model property.
  - **Equivalent (1):** `true` as a throttle. `True == 1`, and 1 ms isn't an option, so it's refused either way.
  - **Equivalent (2):** unsubscribe clearing the pending coins. The sender skips an unsubscribed phone and filters by its (empty) watch set.
- **One flaky test was fixed** before it could mislead: counting GC collections around a `/metrics` render, which allocates enough to trigger a young collection by itself. The test now pauses the automatic collector.
- **Live, through nginx in the Compose stack:**
  - a number or a zoneless moment as `executedAt` or `addedAt` → 422;
  - `?date=0` → 422;
  - `percent: 5.07e27` and `repeat: 1` → 422;
  - the valid forms → 201 / 200;
  - all five processes log `thresholds (20000, 10, 10)` and their frozen heap (174,315 objects in the API, 166,541 in the worker, 156,888 in each ingester).

## 🧠 Backend Concepts Demonstrated

- **Schema-based fuzzing:** generated requests from the OpenAPI document, with checks for 500s, undocumented answers and schema drift.
- **Stateful fuzzing through links:** sequences that create then use their own resources.
- **A reviewed baseline:** accepted findings written down with their reasons, so anything new still fails.
- **Lenient vs strict parsing:** convenient conversions are bugs at an API boundary.
- **Model-based testing:** an independent model of a protocol predicts every answer.
- **Property-based concurrency tests:** random interleavings, then invariants (each phone gets its coins, no leaks).
- **Open-loop load testing and coordinated omission.**
- **Checking the measurement itself:** generator lateness, per-second timelines, orphaned load.
- **Stop-the-world garbage collection:** generations, `gc.freeze()`, thresholds.
- **Profiling a live process:** Python 3.15's sampling profiler attached to a container.

## 🔄 Data Flow

```
REST fuzz
  fuzz_api.py ── starts uvicorn :8017 (test DB, Redis 5) ── seeds market, fx, one person
      │
      ├─ pass "single":   schemathesis  examples + coverage + fuzzing   (ids pinned)
      └─ pass "stateful": schemathesis  stateful (links: create → read → change → delete)
                 │
                 └─ checks: no 500 · documented status · valid accepted · invalid refused
                            minus fuzz_baseline.json (reviewed business rules) → exit code

Stream fuzz (pytest)
  Hypothesis conversation ─► real uvicorn /v1/ws ─► answers
         │                                            │
         └──── model (STREAM_PROTOCOL.md) ── predicted ─┴─► equal?  + barrier ping per message

Load test (inside Compose)
  load_final.py (4 processes, open loop)        chaos_streams (4,000 sockets)
         │  scheduled at N/s                          │
         ▼                                            ▼
       nginx ── api ×2 (asyncio, GC tuned) ─── PostgreSQL · Redis
         │
         └─ Prometheus: ct_gc_pause_seconds, CPU, routes   +  /health probe  +  VM CPU
```

## 📁 Important Files

| File | Why it matters |
| --- | --- |
| `scripts/fuzz_api.py`, `scripts/fuzz_baseline.json` | the REST fuzz, its two passes, the accepted rejections |
| `tests/test_fuzz_findings.py` | each REST finding as a test (27) |
| `tests/test_stream_fuzz.py` | the parser property, the model-based conversation, the churn and leak check |
| `app/schemas/common.py` | `IsoInstant`, `IsoDay`, `BoolIn`: text, never numbers |
| `app/schemas/alerts.py` | `PercentIn` bounded before rounding |
| `scripts/load_final.py` | the open-loop load test |
| `app/core/gc_tuning.py`, `app/core/metrics.py` (`GcPauses`) | the GC finding: measured, then tuned |
| `docs/API_CONTRACT.md` | "Rules for every request" |

## 🧩 Important Classes

- **`GcPauses`**: a Prometheus collector fed by `gc.callbacks`, lock-free on purpose.
- **`Person`** (load test): one simulated app user with its ETag and screens.
- The stream fuzz's **model** functions (`expected_for_subscribe`, `expected_for_ping`): the protocol written apart from the parser.

## 🎤 Interview Notes

- **"What does fuzzing find that tests don't?"** What nobody thought of: a number where a date belongs, a percentage of 5×10²⁷. And it checks that the schema tells the truth.
- **"Why can't you fuzz a WebSocket with Schemathesis?"** It's a conversation, not request → response. Model the protocol and let Hypothesis write conversations; check every answer against the model.
- **"What's coordinated omission?"** A load generator that waits for each answer slows down with the server and hides the delay. Schedule requests at a fixed rate and measure from the scheduled time.
- **"Everything got slow at once, every route, even /health. What do you look at?"** Something process-wide: the event loop, CPU, garbage collection. Measure it (`ct_gc_pause_seconds`) before tuning.

## ✅ Learning Checklist

- [ ] I can run the REST fuzz and explain each baseline entry.
- [ ] I can explain why `"addedAt": 0` was a bug and how `IsoInstant` stops it.
- [ ] I can explain the stream fuzz's barrier ping and its model.
- [ ] I can run the load test, read the generator's lateness and the per-second timeline, and say whether a run is trustworthy.
- [ ] I can explain why a full collection stops every request, and what `gc.freeze()` changes.

## 🔮 Future Improvements

- **More processes per replica** (uvicorn workers, or more replicas): the limit is one core each (finding 8). Nothing in the design stops it: every process has its own hub.
- **Cheaper bodies:** `gzip.compress` is the top CPU entry; compress at nginx, or at a lower level for big lists.
- **An event-loop lag metric** (a timer that measures how late it wakes up): it would have shown finding 7 directly, GC or not.
- **Warm up before full traffic:** readiness after the caches and pools are filled, or a ramp at the load balancer (finding 9).
- **A load generator on its own machine** for numbers past ~450/s.
- **Alert kinds as a discriminated union** in the schema (`oneOf` by `kind`): the apps' generated models would know which fields go together, and two baseline entries would disappear.
- **A market list without prices** (or prices only on the stream): the list's ETag changes every 250 ms, so a 304 almost never happens (finding 11).
