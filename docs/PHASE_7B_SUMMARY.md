# Phase 7B Summary: The Alert Reaches the Phone

Phase 7's second half. 7A fires an alert exactly once and writes what it says; 7B delivers it, to the open app on the stream at once and to the phone in a pocket as a push (FCM), and keeps a record of each delivery.

## 🎯 Phase Goal

"Bitcoin above €65,000" on the lock screen within a second of the trade:
- **never lost:** a crash, a lost message, Redis down or a killed worker must delay a push, never drop it;
- **at least once, shown once:** a push may go twice in a rare failure, but the phone shows it once;
- **not spam:** a crash that fires ten of your alerts buzzes once;
- **not old news:** a push that couldn't go out for 10 minutes isn't sent (it's in the list);
- **to the right person:** a shared phone never shows the previous person's alerts; logout stops pushes;
- **instant in the open app,** without waiting for Google: the stream's `alert` message;
- **measured:** from the exchange's trade to the stream, and to FCM's answer.

## 🧱 What Was Implemented

**Tables (migration `fdc525bafb81`):**
- `devices` (`app/models/device.py`): one row per app installation, keyed by an id the app makes. The person, `platform`, `push_token` (unique), app / OS version, locale, time zone, `last_seen_at`.
- `notifications` became the **push outbox:** `push_state` (PENDING → SENDING → SENT / SKIPPED / FAILED / EXPIRED), `push_attempts`, `push_next_at` (when to look again: the sweep time, a lease's end or a retry), `pushed_at`, `push_note`. Partial index `ix_notifications_push_due` on `push_next_at WHERE push_state IN ('PENDING', 'SENDING')`.
- `refresh_tokens.installation_id`: which installation a login belongs to.
- Notifications that already existed are marked `SKIPPED` ("made before push"). Without that UPDATE they'd have stayed `PENDING` for ever, never due (`NULL <= now` is never true) and inside the partial index.

**Devices (the four rules, from RoamReady):**
- `PUT /v1/me/devices/{installationId}`: an upsert (`INSERT … ON CONFLICT DO UPDATE`). A token held by another installation moves here; the same installation sent by another person becomes theirs. `GET` lists yours; `DELETE` is 204 always.
- **Login with `X-Installation-ID`** takes the installation over: every older session on it is revoked and someone else's device row there is deleted. **Logout** deletes the device. A refreshed session keeps its installation.
- The worker removes devices not seen for 60 days (03:40 daily) and the tokens FCM calls dead.

**The path from a firing to a push:**
- **The firing statement** (7A's CTE) also writes `push_state = 'PENDING'`, `push_next_at = now + 5 s`: fired and "to be pushed" commit together.
- **`AlertAnnouncer`** (`app/ingester/announcer.py`): after each flush's commit, `PUBLISH ct:alerts:fired` with each notification as `GET /me/notifications` shows it, then `enqueue_job("push_alerts_job", ids)`. A 1 s timeout; failures are counted and logged, never raised (the price loop doesn't wait for Redis).
- **`push_alerts_job`** (`app/services/push_delivery.py`):
  1. claim the ids still `PENDING` and younger than 10 minutes → `SENDING`, attempts + 1, a 60 s lease; commit;
  2. read their people's tokens, build one push per device (a **summary** if a person has several), call FCM with no transaction open;
  3. record every outcome in ONE statement (`unnest`), only `WHERE push_state = 'SENDING'`; forget dead tokens; commit.
- **Outcomes:** any device took it → `SENT` ("1 of 2 devices"); no device with a token → `SKIPPED`; only temporary errors → `PENDING` again after 2, 4, 8 … ≤ 60 s; refused or out of attempts (5) → `FAILED`.
- **`sweep_pushes_job`, every 5 s:** expire rows older than 10 minutes (`EXPIRED`), give up rows out of attempts, then claim what's due (`FOR UPDATE SKIP LOCKED`, at most 2,000) and deliver it the same way. It covers a lost announcement, Redis down, a killed worker (its lease ends) and retries.
- **The pushes** (`app/core/push.py`, from RoamReady): title and body as written by 7A; `data` `{type: alert, notificationId, coinId, alertId}`; Android channel `price_alerts`; collapse key `alert-<alertId>` (the next firing replaces the previous one, a duplicate shows once); a TTL of 1 hour. A summary: "4 price alerts" / three titles + "and 1 more", `{type: alerts, count, notificationId}`.
- **The worker** polls its queue every 0.1 s (arq's default is 0.5 s: finding 3) and runs up to 8 jobs.

**The stream:**
- `{"type": "auth", "token": …}`: checked once (the JWT against the real clock, then the account in the database). Answered with `authed {userId, expiresAt}` or `error invalid_token`; the connection stays either way. `token: null` signs out.
- The hub keeps signed-in connections per person and also subscribes to `ct:alerts:fired`: each notification goes to its owner's sockets only, as `{"type": "alert", "notification": {…}}`, made once per notification. Never conflated.
- The sender signs the connection out when the token expires (`auth_expired`); its deadline is in the event loop's clock.

**Also:**
- `scripts/check_fcm.py`: a dry run (FCM checks the key, sends nothing) or one real push.
- `scripts/measure_push.py`, `scripts/live_push.py`: the numbers below.
- The worker warms FCM up at start (finding 5).
- `firebase-admin 7.8.0`, which pins `httpx` to 0.28.1 (it was 0.29.0; the whole suite passes on it).

## 🔍 Findings

**1. The partial index makes the endless sweep free.**
The sweeper runs every 5 seconds for ever, and almost always finds nothing. Next to 1,000,000 delivered notifications:
- with `ix_notifications_push_due` (on `push_next_at`, only for PENDING / SENDING rows): p50 0.52 ms; the index is 8 KB, because delivered rows leave it;
- without it: p50 270 ms, a scan of 230 MB every 5 seconds, growing with the history.

A partial index on the few "in flight" rows also keeps working as the table grows: its size follows the work, not the history.

**2. Ownership checked at the moment of writing: the lease, and the conditional record.**
A worker that pauses past its lease (a long GC, a frozen VM) can wake up after the sweeper re-claimed the row and pushed it. Its record would then overwrite `SENT` with its own late result. The record says `WHERE push_state = 'SENDING'`, so a row someone else finished is left alone. The same idea keeps the sweeper from expiring a row a worker is sending right now: expiry also needs `push_next_at <= now`, and a running lease isn't. Both rules were added to the tests by the mutation check (finding 6).

**3. arq's default poll added 150 ms to every push.**
Price arriving → FCM called, with a real leader and a real arq worker (30 firings each):

| worker poll | p50 | p99 |
| --- | --- | --- |
| 0.5 s (arq's default) | 362 ms | 584 ms |
| 0.1 s (ours) | 214 ms | 364 ms |

A job waits on average half a poll before a worker looks. The cost: a few cheap Redis reads a second per worker. (The rest is the 250 ms flush: on average 125 ms of waiting, plus the statement.)

**4. "Pushed at" must mean "FCM answered".**
`pushed_at` was first stamped with the time the worker started delivering, before calling FCM. Then "trigger → pushed" leaves out Google's round trip, the part we can't control and most want to see. It's now the moment FCM answered, and a retry is timed from then too.

**5. Google's first answer costs a second: warm FCM up at the start.**
With the real key (project `cryptotracker-2dec6`), measured from here:

| FCM call | Time |
| --- | --- |
| the first after a start (an OAuth token from Google + a new connection) | 1,062–1,106 ms |
| warm, one push | p50 213 ms, max 302 ms (20 calls) |
| after 30 s / 90 s idle (token cached, connection rebuilt) | 634 / 460 ms |
| one batch of 10 / 100 / 500 pushes (`send_each_async`) | 321 / 516 / 1,891 ms |

In the live run the first alert after the worker's start was pushed 1.1 s after it reached the stream. The worker now does a dry run to a made-up token at start (`FcmPushSender.warm_up()`, at most 10 s, never fatal): the next live run pushed the first alert 0.53 s after the stream. A broken key also shows at start ("Push: FCM PROBLEM: …") instead of at the first alert. The rest of that 0.53 s is the reconnect after idle; a busy server keeps the connection open.

**6. Three smaller ones:**
- **A parameter inside `CASE` had no type.** `pushed_at = CASE … ELSE :now END` failed with "timestamp vs text": asyncpg sends a parameter whose type PostgreSQL must infer, and a CASE branch gives it nothing to infer from. `CAST(:now AS timestamptz)` fixed it.
- **Autogenerate misses a CHECK added to an existing table.** It found the new columns but not the constraint; it was added by hand, together with the UPDATE that marks old notifications `SKIPPED`.
- **The worker's jobs open their own sessions** (`SessionLocal`, the dev database). The first engine-level tests passed their own checks but delivered nothing: the job read the dev database. The tests now point the worker at the test database, as Phase 3's catalogue tests do.

**7. The mutation check: 34 rules broken on purpose, 34 caught**, after five tests were added and two strengthened. Seven survived the first run:
- **Outbox edge cases** (5): a sweep's limit, giving up after a worker died on its last attempt, a late worker's record, a row being sent not expired from under its worker, a retry having no `pushed_at`. Each now has a test that describes the failure it prevents.
- **Devices** (2): the 60-day rule (the test's other device was seen "now", so `< now` also passed) and the privacy of `GET /me/devices` (no test listed another person's devices).

The new "a sweep takes at most its limit" assertion first claimed that one of two parallel sweepers takes exactly 40 rows; a full run split them 38/22. `SKIP LOCKED` splits by timing, so "at most 40 each" is the rule, and the limit got its own sequential test.

**8. The numbers.**

Measured with `scripts/measure_push.py` (the test database; FCM replaced by a sender that answers at once, so this is our own cost):

| | Result |
| --- | --- |
| the sweep with nothing due, next to 1,000,000 notifications | p50 0.52 ms, p99 2.05 ms (without the partial index: 270 ms) |
| claim 1 / 100 / 2,000 notifications by id | p50 0.7 / 1.4 / 26 ms |
| deliver 1 / 100 / 2,000 (tokens, messages, the sender, one record statement) | p50 1.4 / 2.1 / 29 ms |
| our cost per notification in a 2,000 delivery | 14 µs (2,666 pushes: a third of the people have two devices) |
| the sweeper taking 2,000 rows nobody announced | 23 ms |
| price arrives → FCM called (a running leader + a real arq worker) | p50 214 ms, p99 364 ms (30 of 30 pushed) |

Live, with `scripts/live_push.py` (the real ingester on Coinbase, the API, the worker with `PUSH_PROVIDER=log`, the demo account on a new installation with a WebSocket signed in):

| | Result |
| --- | --- |
| alerts already met when made: POST → on the stream / → pushed | p50 348 / 476 ms (the 1 s sync + the flush) |
| three met at once | 3 on the stream, ONE push: "1 of 1 devices, in a summary of 3" |
| 10 real crossings in 90 s: the exchange's time → committed | p50 279 ms, max 657 ms |
| committed → on the stream | p50 7 ms, max 10 ms |
| committed → pushed (the sender answered) | p50 85 ms, max 114 ms |
| **the exchange's time → on the stream / → pushed** | **p50 287 / 355 ms**, max 666 / 771 ms |
| the outbox afterwards | 16 notifications, 16 `SENT` |
| logout | device gone; `auth null` → `authed {userId: null}`; the next alert `SKIPPED` ("no device with notifications on"), not on the stream |

Live through **real FCM** (`PUSH_PROVIDER=fcm`, the project's key; the device had a made-up token because no app registers a real one yet):

| | Result |
| --- | --- |
| `scripts/check_fcm.py` (dry run) | OK: FCM accepted the key and the project |
| the first alert | FCM answered "not a valid FCM registration token" → `FAILED`, the token removed as dead |
| every later alert of that device | `SKIPPED` ("no device with notifications on"), as it should after a dead token |
| on the stream meanwhile | unchanged: p50 7 ms after the commit |

Still to see: a push arriving on a real phone (its channel, the tap, the collapse key replacing the previous one). That's in the Android app's 7B, once it registers its FCM token (`scripts/live_push.py --token <the phone's token>`).

## 🧠 Backend Concepts Demonstrated

- **The transactional outbox:** the message to send is a row written in the same transaction as the event, so they can't disagree. Here it's the notification row itself.
- **A fast path plus a safety net:** a best-effort announcement for latency, a periodic sweep for correctness.
- **Leases instead of locks held across I/O:** claim with an expiry, commit, do the slow call, then record conditionally.
- **Fencing by state:** "only if still SENDING" stops a late writer (as Phase 2's term fenced a late leader).
- **At least once + idempotent display** (the collapse key) instead of impossible exactly-once delivery.
- **`FOR UPDATE SKIP LOCKED`:** a work queue in PostgreSQL that several workers share without blocking.
- **Retry with exponential backoff, a cap, and an expiry:** temporary errors wait, permanent ones stop, old news is dropped.
- **Partial indexes for "in flight" rows:** the cost follows the work, not the history.
- **Batching an update:** many rows, each with its own values, in one statement (`unnest` of arrays).
- **Device identity vs user identity:** an installation id ties sessions and tokens to the hardware for takeover and logout.
- **Authorization with an expiry on a long-lived connection:** the socket signs itself out.
- **State vs events on one channel:** quotes conflate, alerts don't.

## 🔄 Data Flow

```
Phone ─ POST /auth/login + X-Installation-ID ─► older sessions on it revoked, someone else's device row deleted
Phone ─ PUT /me/devices/{installation} {platform, pushToken} ─► devices (the token moves here if another had it)
Phone ─ WebSocket: auth {token} ─► hub: _by_user[person] += this connection ─► authed

Leader, every 250 ms ─ ONE statement:
        alerts fired (WHERE version AND ACTIVE AND armed)
        + notifications (push_state PENDING, push_next_at = now + 5 s)
   └► AlertAnnouncer (after the commit)
        ├─ PUBLISH ct:alerts:fired {"notifications": [{userId, notification}]}
        │     └► every API process's hub ─► that person's signed-in sockets: {"type": "alert", ...}
        └─ arq: push_alerts_job([ids])
              └► worker: claim (PENDING → SENDING, lease 60 s) ─ commit
                         tokens ─► one push per device (a summary if several) ─► FCM
                         record in ONE statement WHERE SENDING:
                           SENT · SKIPPED · PENDING (retry 2, 4, … 60 s) · FAILED ─ dead tokens forgotten

Worker, every 5 s ─ sweep: older than 10 min → EXPIRED · out of attempts → FAILED
                           due (lost message, dead worker, retry) → claim (SKIP LOCKED) → deliver
Phone ─ POST /auth/logout ─► the device deleted ─► next alert: SKIPPED
```

## 📁 Important Files

| File | Why it matters |
| --- | --- |
| `app/models/alert.py` | the notification as the outbox: the states, why `push_next_at` holds three meanings, the partial index |
| `app/models/device.py` | the four device rules and why the key is the installation |
| `app/services/push_delivery.py` | claim, deliver, record, expire, give up; summaries; every SQL statement explained |
| `app/ingester/announcer.py` | the fast path, and why its failures are only counted |
| `app/ingester/alert_store.py` | the firing statement now also writes the outbox row |
| `app/core/push.py` | the log sender, FCM, what each FCM error means |
| `app/services/device_service.py`, `app/services/auth_service.py` | register, takeover at login, logout |
| `app/stream/session.py`, `app/stream/hub.py`, `app/stream/protocol.py` | `auth`, the expiry, routing alerts to their owner |
| `app/worker/__init__.py` | the push job, the sweeper every 5 s, stale devices daily; the 0.1 s poll |
| `scripts/measure_push.py`, `scripts/live_push.py`, `scripts/check_fcm.py` | the numbers above; the Firebase check |
| `tests/test_push.py`, `tests/test_devices.py`, `tests/test_stream_alerts.py` | 18 + 15 + 9 tests |
| `tests/fixtures/contract/me_devices_v1.json`, `stream_authed_v1.json`, `stream_alert_v1.json` | what the apps decode in their 7B |

## 🧩 Important Classes

- **`Device`**: one app installation. **`DeviceService`**: register, list, remove.
- **`Notification`** (with the push columns): the outbox row.
- **`FiredNotification`**, **`AlertAnnouncer`**: what a flush announces, and the announcing.
- **`Claimed`**: one claimed row, ready to push. **`DeliveryReport`**: what a delivery did (the worker logs it).
- **`PushMessage`**, **`PushResult`**, **`PushSender`** (`LogPushSender`, `FcmPushSender`).
- **`Listener`** (now with `user_id`, `auth_deadline`), **`QuoteHub`** (`sign_in`, `sign_out`, `handle_alerts`), **`Auth`** (the parsed message).

## 🎤 Interview Notes

- **"How do you make sure an event and its notification can't disagree?"** The transactional outbox: write the message to send in the same transaction as the event, and deliver it from there. Here the notification row is the outbox, written by the statement that fires the alert.
- **"Your message bus loses a message. What happens?"** The bus is only a hint for speed. A sweeper reads the outbox every few seconds and delivers whatever is due. With Redis down entirely, pushes arrive ~5 s late instead of never.
- **"A worker crashes in the middle of sending. Now what?"** Its claim is a lease: when it ends, another worker takes the row. The push may go twice (FCM accepted it before the crash), so it carries a collapse key and the phone shows it once. Exactly-once delivery to a phone isn't possible; at-least-once with idempotent display is.
- **"Why not keep the row locked while calling FCM?"** A transaction open during a network call holds a connection and locks for as long as Google takes, and a hung call holds them until a timeout. Claim, commit, call, then record conditionally.
- **"How do several workers share a queue table?"** `SELECT … FOR UPDATE SKIP LOCKED LIMIT n`: each worker locks different rows and nobody waits. The test with two concurrent sweepers proves they split the rows.
- **"Somebody logs into your app on a friend's phone."** Sessions and push tokens are keyed by the app installation. Logging in there revokes the installation's older sessions and moves the device row to the new person, so the friend's alerts stop arriving there.
- **"A WebSocket authenticated with a token that expires in an hour stays open for two."** The server keeps the token's deadline per connection and signs it out at that moment (`auth_expired`); the app refreshes and sends `auth` again.

## ✅ Learning Checklist

- [ ] I can draw the push states and say which job moves a row along each arrow.
- [ ] I can say what `push_next_at` means in PENDING (sweep time or retry) and in SENDING (lease end).
- [ ] I can explain why the firing statement writes the outbox row, instead of the announcer writing it.
- [ ] I can list what the sweeper recovers from (four cases) and how late each push becomes.
- [ ] I can explain why the record has `WHERE push_state = 'SENDING'`, with the late-worker story.
- [ ] I can explain why a push can go twice and why the person sees it once.
- [ ] I can walk through Sara logging in on Omar's phone: tokens, device rows, pushes.
- [ ] I can explain why the stream's token deadline is in loop time, and what the phone does on `auth_expired`.
- [ ] I can explain why a partial index makes the 5-second sweep cost nothing at a million rows.

## 🔮 Future Improvements

- **A real phone** (the apps' 7B): the notification, its channel, the tap, the collapse key. iOS needs an APNs key in the Firebase project before FCM can reach iPhones; the Android debug build (`com.bitfuse.cryptotracker.debug`) needs its own app in the Firebase project, or `google-services.json` won't match it.
- **Keep the FCM connection open** between quiet minutes (it costs ~0.3–0.4 s to rebuild), if the first push after a quiet minute ever matters.
- **Quiet hours and per-device preferences** ("not at night", "only on my phone"), using the stored time zone.
- **Localized push text** from the stored locale (today the server writes English).
- **A pending-push gauge** (`count(*) WHERE push_state IN ('PENDING','SENDING')`, cheap thanks to the partial index) for an alarm when FCM is down.
- **Clean up delivered outbox state** after N days if the notifications table grows large (the notification stays; only the push columns matter while in flight).
- **The apps' 7B:** register the device, the `price_alerts` channel, `auth` on the stream, de-duplicate the push and the stream's `alert` by `notificationId`.
