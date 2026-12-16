# CryptoTracker Stream Protocol, v1

The live market over a WebSocket: what the Android and iOS apps send and receive on `GET /v1/ws`. The code is `app/stream/protocol.py`; example messages from a real session are in [`tests/fixtures/contract/stream_*_v1.json`](../tests/fixtures/contract/), and `tests/test_stream_live.py` keeps them identical to what the server sends.

Version: **v1, Phase 4** (2026-12-15); Phase 7B (2026-12-16) added `auth` / `authed` / `auth_expired` and `alert`. Messages may gain fields at any time; existing ones are never renamed, retyped or removed within v1. Ignore types and fields you don't know.

---

## Connecting

```
wss://<host>/v1/ws          (ws://127.0.0.1:8016/v1/ws in development)
```

- **No login to connect.** The market is public, so the app shows live prices on first launch. A logged-in app sends `auth` to also receive its price alerts (Phase 7B).
- **Every message is one JSON object in one text frame**, with a `"type"`. Binary frames are answered with an `error`.
- **Money is text**, exactly as in REST: `"price": "67240.5"`. Times are UTC ISO-8601 with milliseconds.
- **Compression:** the server accepts per-message deflate, which makes the list screen's traffic about 9× smaller (15 MB an hour becomes 1.6 MB, measured). Whether each client negotiates it (OkHttp, `URLSessionWebSocketTask`) is to be checked in the 7A phases; without it the stream works the same, only bigger.

## A session

```
phone                                   server
  │ ── connect ───────────────────────────▶ │
  │ ◀──────────────────────────── hello ─── │  protocol, heartbeatMs, throttleOptionsMs
  │ ── subscribe {coins, throttleMs} ─────▶ │
  │ ◀───────────────────────── snapshot ─── │  every subscribed coin, as of seq S
  │ ◀─────────────────────────── quotes ─── │  what moved since, at most once per throttleMs
  │ ◀─────────────────────────── quotes ─── │
  │ ◀──────────────────────── heartbeat ─── │  only when nothing else was sent for heartbeatMs
  │ ── subscribe {other coins} ───────────▶ │  the screen scrolled: replaces the subscription
  │ ◀───────────────────────── snapshot ─── │
  │ ── unsubscribe ───────────────────────▶ │  "Paused" in Settings, or the app went to the background
  │ ── auth {token} ──────────────────────▶ │  logged in (Phase 7B): optional, any time
  │ ◀─────────────────────────── authed ─── │  userId, expiresAt
  │ ◀──────────────────────────── alert ─── │  one of YOUR price alerts fired, at once (never conflated)
  │ ◀───────────────────── auth_expired ─── │  the access token ran out: send a fresh one
  │ ◀──────────────────────────── closing ─ │  a deploy: reconnect after retryMs
  │ ◀──── close frame (1012) ────────────── │
```

## Phone → server

| Message | Meaning |
| --- | --- |
| `{"type": "subscribe", "coins": ["bitcoin", "solana"], "throttleMs": 1000}` | Watch exactly these coins (it **replaces** the previous subscription), at most one `quotes` per `throttleMs`. Answered with a `snapshot`. |
| `{"type": "subscribe", "coins": "all", "throttleMs": 2000}` | Every coin the market follows, including ones added later. |
| `{"type": "unsubscribe"}` | Stop the quotes (heartbeats continue). The apps' **Paused** setting. |
| `{"type": "ping", "id": "p1"}` | Answered with `{"type": "pong", "id": "p1"}`. `id` is optional (a short string or number). |
| `{"type": "auth", "token": "<access token>"}` | Phase 7B. Sign this connection in: from now on your price alerts arrive as `alert`. Answered with `authed`, or `error invalid_token` (bad, expired, or a disabled account). Send it again with a refreshed token at any time; another person's token moves the connection to them. |
| `{"type": "auth", "token": null}` | Sign out (the app logged out): answered with `authed` with `userId: null`. The market keeps flowing. |

- `throttleMs` must be one of `hello.throttleOptionsMs`: `[1000, 2000, 5000]`, the apps' 1 s / 2 s / 5 s setting.
- `coins`: at most `hello.maxCoins` (250) ids per subscribe. Ids are the catalogue's (`bitcoin`, `matic-network`), never symbols.
- **Why subscribe replaces:** the phone sends the list on its screen. No "add 3, remove 2" bookkeeping that can drift after a lost message, and the snapshot makes the phone's state right after every subscribe.

## Server → phone

| `type` | Fields | Meaning |
| --- | --- | --- |
| `hello` | `protocol` (1), `serverTime`, `heartbeatMs`, `throttleOptionsMs`, `maxCoins` | First message of every connection. |
| `snapshot` | `seq`, `quotes` | After every subscribe: every subscribed coin's quote as of batch `seq`. **Replace** your state for those coins. |
| `quotes` | `seq`, `quotes` | What moved since the last message, only your coins, at most once per `throttleMs`. **Apply** on top. |
| `heartbeat` | `seq`, `serverTime` | Nothing else was sent for `heartbeatMs` (15 s). The connection is alive. |
| `pong` | `id` (if the ping had one) | |
| `error` | `code`, `message`, `coins` (for `unknown_coins`) | A message the server can't use. **The connection stays open.** |
| `closing` | `reason`, `retryMs` | The server is about to close; wait `retryMs` before reconnecting (`null`: don't retry automatically). |
| `authed` | `userId`, `expiresAt` (both `null` after a sign-out) | Phase 7B. Who this connection is now, and until when (the access token's expiry). |
| `alert` | `notification` | Phase 7B. One of your price alerts fired. `notification` is **exactly** an item of `GET /v1/me/notifications` (decode it with the same DTO). Every one is sent, in order: alerts are never conflated like quotes. |
| `auth_expired` | | Phase 7B. The access token this connection signed in with expired: the connection is signed out (quotes continue). Refresh the token and send `auth` again. |

A quote has the same fields as in `GET /v1/market/quotes`:

```json
{"coinId": "bitcoin", "price": "67301.42", "change24hPct": 1.25, "source": "coinbase", "updatedAt": "2026-12-13T12:00:30.000Z", "stale": false}
```

- `stale` is **pushed**: when a quote gets too old (60 s; 180 s for `coingecko`), the server sends it again with `"stale": true`, with no new price. Show it as old.
- A quiet coin (no trade) is re-sent about every 15 s with a newer `updatedAt`: still current, just not moving.

### The sequence number

`seq` numbers the market's batches (several a second) and **never goes back**, across server restarts and ingester takeovers.

- After a message with `seq` S, your coins are exactly the server's market as of batch S. `quotes` are conflated (only the latest price per coin), so seq **jumps** between your messages. That's normal, not a gap.
- **The server never skips silently.** If its own copy of the market missed a batch (a Redis hiccup), it repairs itself and sends you what changed.
- **When to resubscribe:** after a reconnect, or whenever you doubt your state. Each subscribe returns a full snapshot. Ignore a `quotes` whose `seq` is lower than the last you applied (it can't happen in v1, but it costs one comparison).

## Errors (the connection stays)

| `code` | When |
| --- | --- |
| `invalid_message` | Not JSON, not an object, a binary frame, an unknown `type`, a bad ping `id` |
| `invalid_coins` | `coins` is neither `"all"` nor a list of coin ids |
| `invalid_throttle` | `throttleMs` isn't one of `throttleOptionsMs` |
| `too_many_coins` | more than `maxCoins` ids |
| `unknown_coins` | some ids aren't in the market (`coins` lists them); **the others are subscribed** |
| `invalid_token` | Phase 7B. An `auth` whose token is empty, too long, invalid, expired, or a disabled account's. The connection is signed out; quotes continue. |

## Closing: codes and what to do

The server sends `closing` and then the close frame. Decide from the **close code**; `closing` adds the reason and the wait.

| Code | `reason` | What the phone does |
| --- | --- | --- |
| 1012 | `server_restart` | A deploy. Reconnect after `retryMs` (random 1–10 s, so phones don't all return in the same second). |
| 1013 | `server_full` / `market_unavailable` | This process can't serve you now. Reconnect after `retryMs`. |
| 4000 | `max_age` | The connection lived its hour (spreads load across processes). Reconnect after `retryMs` (0–1 s). |
| 4008 | `slow_consumer` | You stopped reading for 10 s (a tunnel, a frozen app). Reconnect when you can, then resubscribe. |
| 1008 | `too_many_connections` / `too_many_messages` | Policy. `too_many_connections` has `retryMs: null`: don't loop; reconnect only on the user's next action. |
| 1009 | `message_too_big` | A message over 4 KB. A bug in the app: don't loop. |
| 1006 | (no `closing`) | The connection died (network, server crash). Reconnect with jittered backoff: 1 s, 2 s, 4 s… at most 30 s. |

## Limits

| Limit | Value |
| --- | --- |
| A message from the phone | 4 KB |
| Messages from the phone | a burst of 20, then 1 a second |
| Connections per IP | 50 (a carrier's NAT puts many phones behind one IP) |
| Connections per server process | 10,000 |
| A send the phone doesn't read | 10 s, then `slow_consumer` |
| A connection's life | ~1 hour (90–100 % of it, random) |

Keep-alive: the server also sends WebSocket ping frames every 20 s and closes a connection whose pong doesn't come back within 20 s (both OkHttp and URLSession answer pings by themselves). The app-level `heartbeat` is for the phone: **no message at all for 2 × `heartbeatMs` (30 s) means the connection is dead**; close it and reconnect.

## For the app phases (7A)

- **The pipelines keep their shape.** Today `PriceTicker` exposes `StateFlow<Map<CoinId, Quote>>` (Android) / `CurrentValueSubject` (iOS). The WebSocket feeds the same map: `snapshot` replaces the subscribed entries, `quotes` updates them.
- **Subscribe to what's on screen:** the list's visible coins (or `"all"` for the list screen), the detail screen's one coin, at the user's interval setting. **Paused = `unsubscribe`**, and so does going to the background (or close the socket).
- **Reconnect:** on `closing` wait `retryMs`; on 1006 use backoff with jitter; after every reconnect send the subscribe again (the server keeps no session).
- **Decode the fixtures:** `stream_hello_v1.json`, `stream_snapshot_v1.json`, `stream_quotes_v1.json`, `stream_heartbeat_v1.json`, `stream_error_v1.json`, `stream_pong_v1.json`, `stream_closing_v1.json`, and (Phase 7B) `stream_authed_v1.json`, `stream_alert_v1.json`. Unknown `type`s and fields must be ignored, not crash the decoder.
- **Alerts on the stream (the apps' 7B):** when logged in, send `auth` after every connect (the server keeps no session) and after every token refresh; send `auth` with `null` at logout. On `auth_expired`, refresh and send `auth` again. Show an `alert` in-app (a banner, the bell's count) and remember its `notification.id`: the FCM push for the same notification follows a fraction of a second later, so skip a push whose `notificationId` was already shown.
