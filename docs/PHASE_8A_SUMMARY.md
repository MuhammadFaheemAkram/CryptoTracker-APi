# Phase 8A Summary: Running It Like Production

> 8A is the deployment, the observability and the chaos. 8B (next) is REST fuzzing (Schemathesis), a WebSocket protocol fuzz, the final load test and the final docs.

## 🎯 Phase Goal

Run CryptoTracker the way it would run in production, on one machine, and prove it stays correct when things break:

- **One image, every process.** Docker Compose runs 2 API replicas, 2 ingesters (one leads, one waits), the worker, nginx in front, PostgreSQL, Redis, Jaeger and Prometheus.
- **Metrics that answer "is the market healthy?"** Is it moving? Did bad data get in? Do phones get it fast? Do alerts arrive? Plus alert rules for each way it fails.
- **Tracing** from a REST request to its SQL, and one trace that crosses processes: an alert firing in the ingester → its push job in the worker → FCM.
- **Chaos under 4,000 phones**, held from inside the Compose network while the system is broken on purpose. Every phone must come back up to date.

## 🧱 What Was Implemented

**Deployment**
- `Dockerfile`: python:3.15-slim, a non-root user (uid 1000), and one image run as every process (`uvicorn`, `python -m app.ingester`, `python -m app.worker`, `alembic`, the seed). Uvicorn trusts nginx's `X-Forwarded-For` and drains for 15 s on SIGTERM.
- `docker-compose.yml`:
  - **Two networks.** `internal` has no route to the internet: every service is on it, and the API and Redis are on nothing else. `outside` carries what needs the internet (the ingester's exchanges, the worker's CoinGecko and FCM) and what publishes a port.
  - **Internal-only names.** `db.internal`, `jaeger.internal`, `ingester.internal` and `worker.internal` exist on `internal` only (finding 2).
  - **The connection budget.** API 2 × 20 (no overflow) + worker 10 + ingesters 2 × 3 = 56 of PostgreSQL's 100.
  - **Restart and shutdown.** `restart: unless-stopped` on every long-running service. Stop grace periods are longer than the drains.
  - **The Firebase key** reaches only the worker, as a Compose secret (`/run/secrets/firebase`).
  - **Knobs** for tests: `COMPOSE_MARKET_FEED`, `COMPOSE_PUSH_PROVIDER`, `COMPOSE_OTEL_*`, and `COMPOSE_STREAM_MAX_PER_IP` (50 by default, raised for the chaos harness).
- `deploy/nginx/nginx.conf`:
  - two upstreams on the same replicas, re-resolved every 5 s: `api` for REST (keepalive, passive failure check) and `api_ws` for the stream (`max_fails=0`, `least_conn`, finding 1);
  - the WebSocket upgrade, unbuffered, with a 60 s read timeout (4 heartbeats);
  - `X-Forwarded-For` overwritten, never appended;
  - a dead replica costs 500 ms and then the other one answers;
  - `/metrics` returns 404 from outside.

**Metrics** (`app/core/metrics.py`, `app/ingester/metrics.py`; Prometheus at :9096)
- **Counters the code already kept are read at scrape time.** The price path pays nothing; the scrape reads a few integers every 5 s.
  - market: ticks by outcome, batches, seq, stale coins, leader and term;
  - alerts: checks / fired / refused / re-armed, announcements;
  - the hub: batches / gaps / resyncs / Redis losses / alert relays;
  - feeds: connects, trades, gaps, polls.
- **Histograms where the distribution matters**, observed once per batch or message, never per quote per socket:
  - feed lag (exchange → Redis), per source;
  - a batch's age at each API hub;
  - one WebSocket send;
  - FCM's round trip;
  - worker jobs, per job;
  - REST requests by route **template**.
- **Sockets per replica**, and closes by reason.
- **Where each process serves them:** `GET /metrics` on the API, and a small server on :9101 in the ingester and the worker. Prometheus finds every replica by DNS.
- `deploy/prometheus/alerts.yml`: 14 rules: no leader, feed lag (streamed), polled prices old, feed reconnecting, a stale market, bad ticks, phones behind, hub gaps, slow consumers, pushes failing / given up, FCM slow, worker jobs failing, a target down.

**Tracing** (`app/core/tracing.py`, ported from FlagKit; Jaeger at :16696)
- A SERVER span per REST request, with its SQL and Redis calls. Not traced: `/health`, `/ready`, `/metrics` and `/v1/ws`.
- **`alerts.fire`** (always kept) → the fire statement, the PUBLISH, the arq enqueue. **The trace id travels inside the job's arguments** (`trace_context`, W3C `traceparent`), and **`job push_alerts_job`** continues the same trace in the worker → the claim, the device lookup, **`fcm.send`**, the record.
- One trace in ten is kept. Lonely SQL or Redis calls (arq's polling, the lock check) are dropped.
- The trace id appears in JSON log lines (`trace_id`) and on responses (`X-Trace-Id`).

**The chaos harness:** `scripts/chaos_streams.py`. Thousands of phones following the stream protocol (a `closing` → wait its `retryMs`; a dead socket → back off with jitter), printing a timeline every 5 s and a verdict at the end.

**Tests:** 553 pass (was 512), 3 skipped. New files:
- `tests/test_metrics.py` (13 tests): every metric moves when it should, labels are route templates, readers are replaced and never break the scrape, every worker job is measured;
- `tests/test_tracing.py` (11): a request's trace and its SQL; the firing → worker → FCM trace; nothing secret in a span; sampling; what isn't traced;
- `tests/test_deploy_config.py` (18): the nginx, Compose, Dockerfile and Prometheus rules each finding produced.

## 🔍 Findings

**1. nginx shut both API replicas out after a rolling restart, while they sat idle.**
- **Run 1, 4,000 phones.** Restarting api-1 moved its 2,000 phones to api-2 in about 10 s, with no failures. Then api-2 restarted: after 40 s, **11 of 4,000** phones were connected, with 5,000–9,700 failed connects every 5 s. nginx answered `502 no live upstreams`, and both replicas sat at 0.5% CPU.
- **Why.** nginx's log held only **two** real errors, one refused connect per restart. With `max_fails=1`, each refusal marked its replica down. nginx then lets a marked replica back only when a probe request *finishes*. A REST probe finishes in milliseconds; a WebSocket probe finishes when the phone leaves, an hour later. So each replica took one socket every `fail_timeout` (3 s): exactly the +2 every 5 s in the timeline.
- **The fix.** The stream gets its own upstream, `api_ws`, with `max_fails=0`. A refused connect then simply goes to the other replica, and a stopped container leaves Docker's DNS within 5 s anyway. It also gets `least_conn`, so new sockets fill the emptier replica.
- **Run 2.** 0 failed connects; each restart's phones were back within about 10 s (the drain's own spread); the replicas ended at **2,002 / 1,998**. Before the fix, every phone ended up on one replica.

**2. Cutting the leader's internet cut its database too.**
- Postgres is on `outside` (for its published port), and so is the ingester, so by the plain name `db` the ingester reached Postgres over `outside` (DNS answered 172.22.0.3).
- `docker network disconnect outside <leader>` therefore broke the leader's connection. It stepped down (`PendingRollbackError`), and **the market had no leader for 20 s**: the old session held the lock until TCP keepalives (10 s + 3 × 5 s) gave up on it.
- **The fix.** Names that exist only on `internal` (`db.internal`, and the same pattern for Jaeger and the scrape targets).
- **Run 2.** No step-down. The Coinbase feed noticed the silence after 5 s, coins turned stale at their limit (28 of 32 after 60 s, with the phones told), and the market was fresh **6 s after the network came back**.

**3. The leader's SQL was invisible to tracing, with no error.**
- An OpenTelemetry instrumentor is a singleton: a second `SQLAlchemyInstrumentor().instrument(engine=…)` call does nothing at all. The ingester makes its engines after tracing starts (the lock connection, the DDL pool), so they were never instrumented.
- And SQLAlchemy decides when a connection *opens* whether it fires events. An engine instrumented after its first `connect()` stays dark for that connection.
- **The fix.** `instrument_engines()` instruments every engine in the first call, and attaches the library's `EngineTracer` to later ones. The ingester instruments before the lock connects. The firing test fails if the fire statement is missing from the trace.

**4. FastAPI 0.165 broke the route labels.**
- It now includes routers lazily: `scope["route"].path` is `/market/coins/{coin_id}`, without the `/v1` it was included under. Every REST metric would have been labelled with paths that don't exist.
- `route_template()` rebuilds the prefix from the request path's leading segments. (OpenTelemetry's span names were already right: `GET /v1/me/alerts/{alert_id}`.)
- Labelling by template, never by path, keeps one series per route: an alert id in a label would grow Prometheus without limit.

**5. A polled price is "late" by nature.**
- A CoinGecko price is 26–30 s old when we fetch it (CoinGecko's own refresh). A single "feed lag p99 > 2 s" rule would have paged forever.
- Split into `FeedLagHigh` (streamed sources, `source!="coingecko"`) and `PolledPricesOld` (> 120 s).

**6. The lag tail is replayed history, and this Mac's internet flapped.**
- Coinbase's feed lag was p50 0.23 s, but its p99 over one 3-minute window was 17 s. A 60 s sample of everything published showed 104 quotes, none older than 2 s.
- The tail came from reconnects: after each one, Coinbase replays every product's last trade with its true time, and a quiet coin's last trade can be 20 s old.
- The reconnects were real: during the session, DNS lookups from the containers took up to 4.6 s and the Mac reached Coinbase in 1.9 s. The feed kept recovering on its own, but that was visible only in a log line.
- `ct_feed_events_total{feed,event}` now exports the feeds' own counters (connects, disconnects, gaps, polls), and `FeedReconnecting` fires at more than 5 drops in 10 minutes.

**7. Compression doubles a socket's memory, and shrinks its traffic 8.6×.**
- 2,000 sockets per replica, from a 133 MB baseline: **332 MB with permessage-deflate, 231 MB without**. That's about 100 KB vs 49 KB per socket (each compressed socket keeps its own zlib state).
- 30 real all-coin messages: 21,857 bytes raw, 2,528 deflated (**8.6×**).
- Kept on: on mobile data, 8.6× less traffic and radio time is worth 50 KB of server memory per phone (about 0.5 GB per 10,000 sockets).

**8. Crashes, under 4,000 phones** (SIGKILL from the VM, as the kernel's OOM killer would send, so Docker's restart policy applies):

| What | What happened | Phones |
| --- | --- | --- |
| kill -9 the leading ingester | the standby led as the next term **within the same second**, continuing after the last seq | 0 reconnects, 0 behind |
| kill -9 Redis (no persistence: back empty) | restarted in < 1 s; the leader was blind 0.25 s and re-sent every coin; both hubs resynced 0.7 s after the crash | 0 reconnects, 0 behind |
| cut the leader's internet 60 s | (after finding 2) coins stale at their limit, fresh 6 s after it came back | 0 reconnects |
| rolling restart of both API replicas | (after finding 1) each drained with `server_restart` | 4,092 reconnects, 0 failed, all within 10 s |
| kill -9 one API replica (no `closing`) | 2,002 sockets dropped; Docker restarted it | all back within 5 s, 0 failed connects |

Run 2's verdict: **4,000 of 4,000 connected and up to date at the end**, through 6,094 reconnects, with 0 failed connects and 0 phones lost. Reconnect time was p50 3.4 s, p99 9.9 s, max 10.0 s: the server's deliberate drain spread.

There was no restart policy at first: a crashed process would have stayed dead.

**9. One live trace, two processes.**
An alert at the live price, a made-up push token, read back through Jaeger's v3 API:

```
+0.0 ms   17.2 ms  ingester  alerts.fire
+1.0 ms   12.3 ms  ingester    WITH … (fire + notification, one statement)
+14.1 ms   0.4 ms  ingester    PUBLISH ct:alerts:fired
+16.8 ms   0.3 ms  ingester    PSETEX ZADD (the push job, carrying the trace)
+54.4 ms 587.5 ms  worker    job push_alerts_job
+56.9 ms   7.0 ms  worker      UPDATE … SENDING (the claim)
+65.6 ms   8.0 ms  worker      SELECT devices
+74.2 ms 556.3 ms  worker      fcm.send (Google refusing the made-up token)
+631.5 ms  6.4 ms  worker      UPDATE … FROM unnest(…) (the record)
```

The job started 37 ms after the enqueue (arq's poll), and FCM dominates the whole trace.

**10. Under load, one replica holding 4,000 sockets:**
- 0.35 CPU cores and 530 MB;
- about 4,000 sends a second, one send p50 0.5 ms, p99 1 ms;
- a batch reaches the hubs p50 197 ms, p99 496 ms after the exchange's trade;
- the leading ingester at 0.02 cores, the worker 0.02.

**11. Two test-isolation lessons that are also production rules.**
- **A stopped ingester left its metrics reader registered.** In the full suite, the next test read a stale `ct_ingester_leader 0`. Readers are now removed when their process stops: a process reports only what's alive.
- **The per-IP limit (50) caps a one-container load test.** The harness can't fake addresses, because nginx overwrites `X-Forwarded-For` (good), so it runs with `COMPOSE_STREAM_MAX_PER_IP=10000`.

**12. Smaller things:**
- **First boot needs an order.** The worker's sources job ran before the seed, so the exchange feed waited for its next run (minute 7 / 37). The README seeds first.
- **The Firebase secret was readable by the container's uid 1000.** Colima's mount kept the host file readable; on a Linux host a mode-600 file owned by another uid wouldn't be. Production uses a secrets manager.
- **Jaeger 2.23 answers on `/api/v3/…`.** The old `/api/traces` is 404.

**Mutation check:** 32 of 32 caught (`mutate_ct8a.py`, 33 mutants over the metrics, tracing, nginx, Compose and alert rules). One mutant was skipped: its pattern (the `X-Forwarded-For` overwrite) appears in both nginx locations, so the script refused to guess which one to change.

## 🧠 Backend Concepts Demonstrated

- **One image, many processes:** the same build is the API, the ingester, the worker and the migration; the command differs.
- **Network segmentation:** a network with no route out, and the subtle part: on two networks, *which* network a name resolves on.
- **Reverse proxy for WebSockets:** the upgrade, no buffering, timeouts longer than heartbeats, re-resolving replicas.
- **Passive health checks, and when they hurt:** a check whose probe never finishes never revives a replica.
- **Load balancing long-lived connections:** `least_conn` instead of round robin.
- **Graceful drain vs crash:** a `closing` message with a spread retry time vs a dead socket and client back-off with jitter.
- **Restart policies,** and crash vs manual stop.
- **Pull-based metrics:** Prometheus scrapes each replica, found by DNS; counters read at scrape time cost the hot path nothing.
- **Histograms and quantiles,** and label cardinality (templates, never ids).
- **Alert design:** symptoms the users feel, `for:` so a blip doesn't page, separate rules for things that are normal at different scales.
- **Distributed tracing:** spans, parents, context propagation through a queue (W3C `traceparent` in the job's arguments), head-based sampling with exceptions.
- **Chaos engineering:** break one thing at a time under realistic load and measure what users see.
- **Trade-offs measured, not guessed:** compression's memory vs bandwidth.

## 🔄 Data Flow

```
Phones ──► nginx :8096 ─┬─ /v1/ws ──► upstream api_ws (least_conn, max_fails=0) ─┐
                        ├─ /v1/...──► upstream api (keepalive, max_fails=1) ─────┤
                        └─ /metrics ─► 404                                       ▼
                                                    api ×2 (uvicorn, hub per process)
                                                         │  SUBSCRIBE ct:market:batches, ct:alerts:fired
Coinbase / CoinGecko ─(outside)─► ingester ×2 ──► Redis ◄┘
                                  leader by advisory lock (db.internal)
                                  ├─ PUBLISH batches every 250 ms
                                  └─ alerts.fire ─► notifications + PUBLISH + arq job {ids, trace_context}
                                                                   └─► worker ─(outside)─► FCM

Prometheus :9096 ── every 5 s ──► api:8016/metrics ×2, ingester.internal:9101 ×2, worker.internal:9101
Jaeger :16696 ◄── OTLP (jaeger.internal:4318) ── api, ingester, worker (1 trace in 10; alerts.fire always)
```

## 📁 Important Files

| File | Why it matters |
| --- | --- |
| `Dockerfile`, `.dockerignore` | one image, non-root, no `.env` or `secrets/` inside |
| `docker-compose.yml` | the whole system, the two networks, internal-only names, the connection budget, restart policies, the secret |
| `deploy/nginx/nginx.conf` | the two upstreams and why the stream's has `max_fails=0` and `least_conn` |
| `deploy/prometheus/prometheus.yml`, `alerts.yml` | what is scraped, the 14 rules |
| `app/core/metrics.py` | the registry, readers vs histograms, serving |
| `app/ingester/metrics.py` | the market, alerts, feeds and leadership, read at scrape time |
| `app/core/tracing.py` | sampling, the singleton trap, the trace through the queue |
| `app/core/middleware.py` | route templates (the FastAPI 0.165 fix), `X-Trace-Id` |
| `scripts/chaos_streams.py` | the harness |
| `tests/test_metrics.py`, `tests/test_tracing.py`, `tests/test_deploy_config.py` | 13 + 11 + 18 tests |

## 🧩 Important Classes

- **`Reader`** / **`register_reader`**: a collector that calls a function at each scrape; registered by name, so a new engine or hub replaces the old one.
- **`IngesterMetrics`**: holds the current engine (none on a standby).
- **`CryptoTrackerSampler`**: keeps `alerts.fire`, drops lonely client spans, keeps 1 root in 10.
- **`traced_job`** / **`observed_job`**: a span and a timing for every worker job, names preserved for arq.
- **`Fleet`** / **`Phone`** (the harness): the protocol a real app follows, and the up-to-date verdict.

## 🎤 Interview Notes

- **"How do you know the market is healthy?"** Feed lag per source, stale coins, a leader present, batch age at each API, slow-consumer closes, push outcomes. Each has an alert with a `for:` so a blip doesn't page, and the lag rule treats a polled source differently from a streamed one.
- **"A rolling restart made every client fail. Why?"** nginx's passive health check needs a probe request to finish before a marked server comes back, and a WebSocket finishes only when the client leaves. Give long-lived connections their own upstream without `max_fails`, and balance them with `least_conn`.
- **"You put a service on an internal network. Is that enough?"** No: a container on two networks resolves a shared name on either. Cutting its internet cut its database. Use names that exist on the internal network only.
- **"How does a trace cross a queue?"** Put the W3C `traceparent` in the job's arguments and start the consumer span with it as the parent. Keep rare, important roots (an alert firing) whatever the sampling ratio.
- **"Is compression worth it on a WebSocket?"** Measure: here 8.6× less traffic for 50 KB more memory per socket. For phones, yes.

## ✅ Learning Checklist

- [ ] I can explain why the API and Redis have no route to the internet, and why `db.internal` exists.
- [ ] I can explain what nginx does with a WebSocket upgrade, and why `max_fails` broke the rolling restart.
- [ ] I can say which metrics are read at scrape time and which are histograms, and why.
- [ ] I can follow one alert from the ingester to FCM in Jaeger.
- [ ] I can run the chaos harness and read its timeline: connected, behind, reconnects, failed connects.
- [ ] I can explain what a SIGKILL of the leader, of Redis and of an API replica each did to the phones.
- [ ] I can say why the lag p99 had a 17 s tail while p50 was 0.23 s.

## 🔮 Future Improvements

- **8B:** Schemathesis against the OpenAPI schema, a WebSocket protocol fuzz, the final load test, the final docs.
- **A leader that can't see the market should step down.** In finding 2's run, a leader with no internet kept the lock while a standby with internet waited. Step down after N seconds with no ticks from any feed, and wait before competing again, so that a healthy standby wins (and nothing flaps when both are cut).
- **Alertmanager** to route the rules to Slack or a pager; persistent storage for Jaeger and Prometheus.
- **Tail-based sampling** (keep every slow or failed trace) with an OpenTelemetry Collector in front of Jaeger.
- **Rebalancing after a crash.** `least_conn` steers new sockets, but after a crash the survivor keeps everyone until the hour-long connections rotate. The API could ask a share of its phones to move.
- **TLS at nginx, and a secrets manager** instead of a mounted key file.
