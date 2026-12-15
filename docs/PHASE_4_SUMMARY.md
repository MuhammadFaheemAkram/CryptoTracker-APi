# Phase 4 Summary: The Live Stream to the Apps

## 🎯 Phase Goal

Get the live market from Redis to thousands of phones, each at its own pace, and keep any phone from slowing down the others:
- `GET /v1/ws` and a written protocol (`docs/STREAM_PROTOCOL.md` v1): subscribe to the coins on screen (or `all`) at the apps' 1 s / 2 s / 5 s; Paused = unsubscribe;
- one Redis subscription per API process (a `QuoteHub`), a latest-value buffer per connection, sent at that connection's pace;
- a snapshot on subscribe with nothing missed, sequence numbers;
- backpressure (conflation, then `slow_consumer`), heartbeats, size and rate limits, connection caps;
- a graceful drain on deploy, and the reconnect storm measured;
- measured: 2,000 sockets, tick → phone latency, memory per socket, CPU per 1,000 sockets.

## 🧱 What Was Implemented

**The protocol (`app/stream/protocol.py`, pure):**
- Parses the phone's three messages (`subscribe {coins | "all", throttleMs}`, `unsubscribe`, `ping {id?}`) into `Subscribe` / `Unsubscribe` / `Ping`, or raises `ProtocolError(code)`.
- Builds the server's seven messages: `hello`, `snapshot`, `quotes`, `heartbeat`, `pong`, `error`, `closing`.
- Every close reason maps to a close code: 1012 restart, 1013 full / no market, 4000 max age, 4008 slow consumer, 1008 policy, 1009 too big.
- `quotes` and `snapshot` are joined from ready-made quote fragments, so nothing is JSON-encoded per phone.

**The hub (`app/stream/hub.py`), one per API process:**
- **Its own copy of the whole market** (seq + every coin's latest quote). It subscribes to `ct:market:batches` first, waits for Redis to confirm, then reads the snapshot (`read_snapshot`, atomic), so no batch falls between the two. Then it applies every batch.
- **`subscribe()` is synchronous:** the phone joins the listeners and gets the snapshot as of `seq` in one step, from memory. No `await` in between means no gap, and a reconnect storm costs no Redis reads.
- **Batch numbers:** an old or repeated batch is ignored. A jump (a lost batch) is applied, then the snapshot is read again, and phones get only what changed.
- **A Redis outage** keeps every phone connected. The hub reconnects (1 s, 2 s, 4 s… at most 10 s, with jitter), reloads the snapshot and tells each phone what changed meanwhile.
- **Stale is pushed:** a heap of "turns stale at" moments. When one passes, the phones watching that coin get it again with `"stale": true`, with no batch needed.
- **Listeners are indexed by coin** (plus an "all" set), so a batch only touches the phones watching a coin that moved.
- **Quote fragments are cached** per (quote, stale): built once, sent to every phone.
- **Counts per process and per IP;** `drain(reason)` gives each phone its own random `retryMs`; `wait_empty(seconds)`.

**The session (`app/stream/session.py`), one per phone:**
- **A receiver** reads, validates (4 KB, a token bucket of 20 then 1/s) and answers by putting messages in the outbox.
- **A sender, the only writer:**
  - the outbox first (never throttled);
  - then the coins that moved, at most once per `throttleMs` (the snapshot counts as that period's message);
  - a heartbeat after 15 s of silence;
  - `max_age` after 54–60 min.
- **Each send has a 10 s limit.** One that can't finish closes the phone with `slow_consumer`. uvicorn writes a frame only once the socket is writable, so giving up never leaves half a frame.
- **Refusals** (draining, no market, full process, too many per IP) are sent as `closing` + close code, after `accept`.
- **One log line per connection:** why it closed, how long it lived, messages and quotes out, messages in.

**The app (`app/main.py`, `app/api/routes/stream.py`):**
- `GET /v1/ws`: public, no login.
- The lifespan starts the hub at startup (not at the first phone) and closes it at shutdown.
- **`drain_streams_on_exit`:** on SIGTERM, every phone gets its `closing` first. **Only then** (or after `stream_drain_seconds`, 5 s) is uvicorn's own handler called. A second signal stops at once.

**Settings:**
- `stream_throttle_options_ms` [1000, 2000, 5000], `stream_heartbeat_seconds` 15, `stream_send_timeout_seconds` 10, `stream_max_seconds` 3600;
- `stream_reconnect_min/max_ms` 1000–10000, `stream_drain_seconds` 5;
- `stream_max_connections` 10,000, `stream_max_connections_per_ip` 50;
- `stream_max_message_bytes` 4096, `stream_messages_burst` 20 and `stream_messages_per_second` 1, `stream_max_coins` 250.

**Docs and contract:**
- `docs/STREAM_PROTOCOL.md` v1: every message, error and close code, and what the phone does.
- 7 fixtures in `tests/fixtures/contract/`, kept equal to a real session by a test: `stream_hello`, `snapshot`, `quotes`, `heartbeat`, `error`, `pong` and `closing` (each `_v1.json`).

**Tests:** 260 (Phase 3 ended at 231), + 3 opt-in live:

| File | Tests |
| --- | --- |
| test_stream_protocol.py | 4: subscribe (coins, all, paces), every refusal (bool as int, bad ids, too many), ping ids, the built messages |
| test_stream_hub.py | 10: snapshot as of seq, who hears what, conflation (40 moves = 1 change), old/repeated batches, a gap asks for a resync, a resync sends only the diff, stale pushed once, unsubscribe/remove, the drain's spread, fragment caching, `wait_empty` |
| test_stream_live.py | 15, a real uvicorn + real clients + Redis: the pace and conflation; unsubscribe and resubscribe; errors that keep the connection; heartbeats; stale pushed with no batch; a gap repaired from the snapshot; a Redis blip (`CLIENT KILL TYPE pubsub`) with the phone still connected; **a slow consumer** (raw TCP, never reads) closed while a healthy phone never waits over 0.5 s; per-IP, size and rate limits; a full process and no market; the drain; max age; SIGTERM ordering; **a phone ending with exactly Redis's market** after 150 batches and 6 resubscribes; the 7 contract fixtures |

**Mutation check:** **20/20 caught**. Each Phase 4 rule was broken on purpose, one at a time (old batches ignored, a gap asks for a resync, `all` phones hear every coin, stale pushed, the fragment cache keyed by staleness, a reconnect reloads the market, the drain waits, unsubscribe, the phone's pace, the snapshot counting as that period's send, the slow-consumer limit, heartbeats, max age, the message rate and size, both caps, refusals while draining, uvicorn only after the drain, only the apps' paces), and each time a test failed. Every pytest run was capped at 120 s, so a hang would have counted as caught instead of stalling the check.

**Measured** (2026-12-15, `scripts/measure_stream.py`, one MacBook): a simulated market where every coin moves every 100 ms, so every batch carries all 32 coins. Every phone subscribes to `all` at 1,000 ms (the list screen at the fastest setting):

| | 2,000 phones, compression on | 2,000 phones, compression off | 5,000 phones, compression on |
| --- | --- | --- | --- |
| Freshest quote's age at the phone (tick → phone) | p50 116 ms, p99 270 ms | p50 103 ms, p99 216 ms | p50 193 ms, p99 336 ms |
| Messages | 0.99 per phone per second | 0.98 | 0.98 |
| API memory | **94 KB per phone** | **53 KB per phone** | 100 KB per phone |
| API CPU | **15.1 % of a core per 1,000 phones** | **11.5 %** | 11.1 % (56 % for 5,000) |
| Bytes per phone, list screen, 1 s | **1.6 MB an hour** (4.3 KB → 0.46 KB a message, 9.3×) | 15.1 MB an hour | |

| Storm (2,000 phones move from API A to B) | Result |
| --- | --- |
| SIGTERM on A, **before the drain fix** | all back within 1.2 s; 1,383 reconnects in one second |
| SIGTERM on A, after the fix | 50 % back after 5.7 s, all after 10.2 s; busiest second 245; 0 failed; all closed 1012 with `closing` |
| `kill -9` on A (no `closing`, phones come back at once) | all back within 1.0 s; 2,000 in one second; 0 failed (loopback, no TLS) |

## 🔍 Findings

1. **uvicorn closes every WebSocket itself on shutdown, and that defeated the drain** (found by the measurement). FlagKit's order was: start the drain, then call uvicorn's handler at once. That was fine for its SSE streams, which uvicorn waits for. For WebSockets, uvicorn's shutdown sends close 1012 to every connection within about 0.1 s, with no `closing` and no `retryMs`. With 200 phones our goodbyes won the race; with 2,000 most lost it, and every phone came back within 1.2 s (1,383 in one second). Fix: uvicorn hears about the signal only after the drain has sent every goodbye (5 s at most). After the fix the reconnects spread over 1–10 s and the busiest second has 245. A test pins the order.
2. **Compression costs 41 KB of memory and 3.6 % of a core per 1,000 phones, and saves 90 % of the bytes.** Per-message deflate keeps a compressor per connection, and its history between messages is why it does so well on a stream of similar messages: a 32-coin message is 4.3 KB of JSON and 0.46 KB on the wire. For phones on mobile data (and their battery: the radio stays awake for every byte), 15 MB → 1.6 MB an hour decides it: **compression stays on** (uvicorn's default). Phase 8 can trim the memory with smaller deflate windows if uvicorn exposes them.
3. **The fan-out is cheap; the age is mostly batching.** The freshest quote reaches a phone in ~100–200 ms (p50) and ≤ 340 ms (p99), even at 5,000 phones, and the ingester's 250 ms batching is most of it. CPU grows linearly, about 11–15 % of a core per 1,000 phones, so one process can hold ~5,000–7,000 phones at 1 msg/s. The limit at scale is memory with compression (~100 KB per phone, ~1 GB at 10,000) before CPU.
4. **The kernel's listen backlog is a reconnect-storm limit.** macOS caps it at 128 (`kern.ipc.somaxconn`), whatever uvicorn's `--backlog` asks for. Connecting 5,000 phones at 2,000 a second made 1,413 attempts fail; they were retried and all connected within 4 s. This is another reason for the drain's random `retryMs`. Phase 8 (Linux): raise `net.core.somaxconn` and give uvicorn `--backlog 2048`.
5. **A quiet market isn't a lost Redis.** The shared Redis client has a 0.5 s socket timeout. If that applied to the hub's pub/sub reads, every quiet half second would look like an outage. It doesn't (pub/sub reads use their own timeout). A test checks `redis_losses == 0` on a quiet connection.
6. **"Wait until quiet" doesn't work with heartbeats.** The first version of the consistency test waited for silence to know the phone was done. Heartbeats (every 0.3 s in tests) meant it never came. A phone app must not wait for silence either: compare state or `seq` instead.

## 🧠 Backend Concepts Demonstrated

1. **Fan-out** of one upstream to thousands of downstreams, with an index by interest.
2. **Conflation:** latest value wins, per consumer, with bounded memory (a set of changed keys, not a queue).
3. **Per-consumer pacing** (throttle) separate from the producer's rate.
4. **Backpressure isolation:** one task per consumer, a send deadline, and eviction of slow consumers.
5. **Snapshot + deltas with no gap:** subscribe before you read; a synchronous join in memory.
6. **Sequence numbers** for ordering, deduplication and gap detection, and self-repair from the snapshot.
7. **Single writer per connection** to keep message order.
8. **Graceful drain** with jittered reconnect hints, coordinated with the server's own shutdown.
9. **Push-on-time events** (staleness) with a min-heap of deadlines.
10. **Protocol design:** replace-not-diff subscriptions, close codes, errors that keep the connection, versioning, contract fixtures.
11. **Load testing a WebSocket server:** latency at the consumer, memory per socket, CPU per 1,000, reconnect storms.

## 🔄 Data Flow

**A Bitcoin trade reaching a phone on the list screen (1 s pace):**
1. The ingester's leader publishes batch 1042 (Phase 2–3) with Bitcoin's new price.
2. Each API process's `QuoteHub` gets it from Redis pub/sub. 1042 = 1041 + 1, so there's no gap. It stores Bitcoin's quote and marks Bitcoin "changed" for every phone watching Bitcoin or `all`.
3. A phone's sender wakes up. Its last `quotes` went out 0.7 s ago, so it sleeps 0.3 s more. Batches 1043 and 1044 move Bitcoin again; it's still one mark.
4. At 1.0 s it sends `{"type":"quotes","seq":1044,"quotes":[…bitcoin's latest…]}`, built from the hub's cached fragment.

**Subscribe:**
1. The receiver parses the subscribe.
2. `hub.subscribe()` runs synchronously: unindex the old coins, index the new ones, clear the marks, take the fragments as of `hub.seq`.
3. The `snapshot` goes into the outbox, and the sender sends it before anything else.

**A deploy:**
1. SIGTERM: `drain()` gives each phone `closing {server_restart, retryMs: 1000–10000}` and close 1012.
2. `wait_empty()` returns once every phone has left (or after 5 s), and only then does uvicorn shut down.
3. The phones reconnect to the other process over the next 1–10 s, and each resubscribes.

## 📁 Important Files

| File | What |
| --- | --- |
| `app/stream/protocol.py` | the messages, codes and parsing rules |
| `app/stream/hub.py` | the market in memory, fan-out, gaps, resync, stale push, drain |
| `app/stream/session.py` | one phone: receiver, sender (pace, heartbeat, slow consumer, max age), refusals |
| `app/main.py` | `drain_streams_on_exit`: goodbyes before uvicorn's shutdown |
| `docs/STREAM_PROTOCOL.md` | the protocol for the app phases |
| `tests/test_stream_live.py` | the real server, the slow consumer, the consistency test |
| `scripts/measure_stream.py` | thousands of phones, the storms |

## 🧩 Important Classes

- **`QuoteHub`:** one per process; the market, the listeners, the Redis subscription.
- **`Listener`:** one phone as the hub sees it (its coins, its changed set, its outbox).
- **`StreamSession`:** one phone's receiver and sender.
- **`Subscribe`, `Unsubscribe`, `Ping`, `ProtocolError`:** the parsed messages.

## 🎤 Interview Notes

- **"How do you fan out a market feed to 10,000 WebSockets?"**
  - One upstream subscription per server process.
  - An in-memory copy of the latest state, and an index from coin to subscribers.
  - Per connection: a set of changed keys (conflation) and its own sender task at its own pace.
  - Messages are joined from per-quote fragments encoded once.
  - Measured: ~11–15 % of a core per 1,000 phones at one message a second.
- **"What about a slow client?"**
  - It only blocks its own task; its pending state is bounded (one entry per coin).
  - A send that can't finish in 10 s evicts it with a close code that says "slow consumer".
  - Tested with a raw TCP client that never reads: the healthy client's longest wait stayed under 0.5 s.
- **"How does a new subscriber get a consistent snapshot?"**
  - Subscribe to the channel first, then read the snapshot atomically. Batches with a seq at or below it are already included; the rest are new.
  - Per phone, it's a synchronous join against the in-memory copy.
- **"How do you deploy without a reconnect storm?"**
  - Each client gets "closing, retry in N ms", with N random over ~9 s.
  - The catch: the server framework's own shutdown closes sockets immediately, so it must start only after the goodbyes are sent. We measured the difference: 1,383 reconnects in one second, against 245.
- **"Would you compress?"**
  - Per-message deflate: 9× less data for phones, for ~40 KB of memory and ~25 % more CPU per connection. On mobile, yes.

## ✅ Learning Checklist

- [ ] I can explain why the hub subscribes BEFORE reading the snapshot, and why a phone's subscribe has no `await` inside.
- [ ] I can explain conflation with a set of changed coins, and why it bounds memory.
- [ ] I can say why only the sender task writes to the socket.
- [ ] I can walk through what happens to a phone that stops reading, and why the others don't notice.
- [ ] I can explain how a gap in batch numbers is detected and repaired.
- [ ] I know why uvicorn's handler must run after the drain, and what the measurement showed.
- [ ] I can argue for or against per-message compression with the numbers.
- [ ] I can read a close code and say what the phone should do.

## 🔮 Future Improvements

- **Phase 5:** a `LIVE` chart history endpoint, so the detail screen starts full; the detail screen subscribes to one coin.
- **Phase 7:** the `auth` message and `alert` messages on the same connection.
- **Phase 8:**
  - nginx in front (WebSocket upgrade, `--proxy-headers` for real client IPs), Linux `somaxconn`, `--backlog 2048`;
  - metrics: phones per process, fan-out lag, slow consumers, conflated marks, drains;
  - chaos: a rolling restart under 4,000 phones.
- Smaller deflate windows (if uvicorn exposes them) to cut compression memory.
- A shared encoded message for phones with identical subscriptions (`all` at the same pace), if CPU ever matters more than simplicity.
