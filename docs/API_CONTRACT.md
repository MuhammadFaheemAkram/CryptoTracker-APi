# CryptoTracker API Contract

What the Android and iOS apps can rely on. Fields may be **added** at any time; existing ones are never renamed, retyped or removed within `/v1`. Example bodies live in [`tests/fixtures/contract/`](../tests/fixtures/contract/), and `tests/test_contract.py` keeps them identical to what the server really sends.

Version: **v1, Phase 3** (2026-12-14).
- Phase 2 added `GET /v1/market/quotes` and live prices (`source: simulated`).
- Phase 3 added real prices (`source: coinbase` / `coingecko`) and `quote.stale`.
- Phase 7B added devices (`/v1/me/devices`), the optional `X-Installation-ID` header at login, and push notifications for price alerts.

Nothing existing changed.

---

## Rules for every response

| Rule | Example | Why |
| --- | --- | --- |
| JSON keys are camelCase | `marketCap`, `change24hPct`, `sparkline7d` | What Kotlin and Swift developers write. Digits stay as they are: `24h`, not `24H`. |
| **Money is text** | `"price": "67240.5"` | A JSON number is read as a double, which can't hold most decimals exactly. Parse it with `BigDecimal` (Kotlin) / `Decimal(string:)` (Swift). |
| Money text is the shortest exact form | `"67240.5"`, `"0.0000241"`, `"1324500000000"` | No trailing zeros, never an exponent. Format it for people on the phone. |
| Percentages and chart points are numbers | `"change24hPct": 2.41`, `"sparkline7d": [66182.571, …]` | Only drawn or displayed, never added up or sent back. A double is plenty. |
| Times are ISO-8601 UTC with milliseconds | `"2026-12-13T12:00:30.000Z"` | Convert to the phone's own time zone for display. |
| `null` means "not known / doesn't exist", never 0 | `"totalSupply": null`, `"quote": null` | A coin with no supply cap, or no price yet, is a real state. |
| Unknown fields must be ignored | see `market_coins_future.json` | The server adds fields without a new version. Android: `ignoreUnknownKeys = true`; Swift's `Decodable` ignores them already. |

## Rules for every request (Phase 8B)

Found by fuzzing: the server used to read some wrong types "generously". It no longer does; each of these is a `422`:

| Field | Send | Refused |
| --- | --- | --- |
| A moment (`executedAt`, `addedAt`) | ISO-8601 **text with a zone**: `"2026-12-13T12:00:30Z"`, `"2026-12-13T17:00:30+05:00"` | a number (`0`, `1765000000`: seconds since 1970 are a bug, not a date), text without a zone (`"2026-12-13T12:00:30"`) |
| A day (`?date=` on `/v1/fx`) | `YYYY-MM-DD` | `0`, `20261213`, `2026-12-1` |
| A switch (`repeat`) | `true` / `false` | `1`, `0`, `"true"` |
| A percentage (`percent`) | a JSON number from `0.01` to `1000` (kept to 2 decimals) | text (`"5"`), `0.001` (rounds to 0), anything above 1000 |

## Errors

Every error has one shape ([`error_not_found_v1.json`](../tests/fixtures/contract/error_not_found_v1.json)):

```json
{"detail": "No coin with the id 'bitcoin2'.", "code": "NOT_FOUND", "requestId": "…"}
```

- `code` is for code (switch on it); `detail` is for people and may change wording.
- `VALIDATION_ERROR` adds `errors: [{field, location, message}]`.
- `requestId` is also in the `X-Request-ID` header. Show or log it: it finds the request in the server logs.
- `429 RATE_LIMITED` and `503 SERVER_BUSY` carry `Retry-After` (seconds).

Codes in Phase 1: `VALIDATION_ERROR`, `UNAUTHORIZED`, `FORBIDDEN`, `NOT_FOUND`, `METHOD_NOT_ALLOWED`, `CONFLICT`, `EMAIL_TAKEN`, `RATE_LIMITED`, `SERVER_BUSY`, `INTERNAL_ERROR`. Phase 6A: `WATCHLIST_FULL`, `NOT_IN_WATCHLIST` (both 422). Phase 6B: `INSUFFICIENT_BALANCE`, `TRANSACTION_ID_TAKEN` (409); `FX_RATE_UNAVAILABLE`, `PORTFOLIO_FULL` (422). Phase 7A: `ALERT_ID_TAKEN` (409), `ALERTS_FULL` (422).

---

## Market (public, no login)

### `GET /v1/market/coins`

Every listed coin, by market-cap rank (coins without a rank last; ties by id). Fixture: [`market_coins_v1.json`](../tests/fixtures/contract/market_coins_v1.json).

```json
{
  "currency": "USD",
  "coins": [
    {
      "id": "bitcoin",
      "symbol": "BTC",
      "name": "Bitcoin",
      "rank": 1,
      "marketCap": "1324500000000",
      "volume24h": "42180000000",
      "circulatingSupply": "19710000",
      "totalSupply": "21000000",
      "allTimeHigh": "73750.07",
      "sparkline7d": [66182.571, 66036.131, "…", 67240.5],
      "quote": {
        "price": "67240.5",
        "change24hPct": 2.41,
        "source": "seed",
        "updatedAt": "2026-12-13T12:00:30.000Z",
        "stale": false
      }
    }
  ]
}
```

| Field | Type | Notes |
| --- | --- | --- |
| `currency` | text | The currency of every amount in the body. Always `USD` until Phase 6. |
| `id` | text | Stable forever. Store this, never the symbol (MATIC became POL; the id `matic-network` didn't change). |
| `symbol` | text | Upper-case. |
| `rank` | int or null | |
| `marketCap`, `volume24h`, `circulatingSupply`, `allTimeHigh` | money text | |
| `totalSupply` | money text or null | null = no fixed supply. |
| `sparkline7d` | numbers | Oldest first. May be empty. |
| `quote` | object or null | null = no price yet. |
| `quote.price` | money text | Always above 0. |
| `quote.change24hPct` | number | Percent: `2.41` = +2.41 %. |
| `quote.source` | text | `coinbase` (a live trade, or Coinbase confirming no trade since), `coingecko` (polled every 60 s: coins Coinbase doesn't trade, and everyone's fallback), `simulated` (the demo market), `seed` (never moved since the database was seeded). Treat unknown values as "some source". |
| `quote.updatedAt` | time | When the price was true, not when it was sent. A quiet coin's time still moves: Coinbase confirms "no trade since" every second, and the server re-sends such a price at least every 15 s. |
| `quote.stale` | bool | `true` when the price is older than its source allows: 60 s for `coinbase` (and others), 180 s for `coingecko`. Show it as old (grey it out, "as of 12:04"), never as live. The server decides with its own clock, so a phone with a wrong clock still gets it right. Phase 3. |

Headers:
- `ETag: "mk-…"`: send it back as `If-None-Match` to get `304 Not Modified` with no body.
- `Cache-Control: public, max-age=5`: OkHttp's and URLSession's caches may reuse it for 5 s.

Prices move up to 4 times a second (Phase 2). The list is meant for opening a screen; for prices alone, use `/v1/market/quotes` or, for live prices, the stream below.

### `GET /v1/market/quotes` (Phase 2)

The live market, prices only: every listed coin's latest quote, in rank order. Fixture: [`market_quotes_v1.json`](../tests/fixtures/contract/market_quotes_v1.json).

```json
{
  "currency": "USD",
  "seq": 1042,
  "quotes": [
    {"coinId": "bitcoin", "price": "67301.42", "change24hPct": 2.5, "source": "simulated", "updatedAt": "2026-12-13T12:00:31.250Z", "stale": false},
    {"coinId": "ethereum", "price": "3512.18", "change24hPct": -1.24, "source": "seed", "updatedAt": "2026-12-13T12:00:30.000Z", "stale": false}
  ]
}
```

| Field | Type | Notes |
| --- | --- | --- |
| `seq` | int | The number of the latest market batch included. Only ever goes up (also across server restarts). Phase 4's stream sends batches with the same numbers: a batch with a higher `seq` is news, a lower one is already in this snapshot. |
| `quotes[]` | objects | Each quote's fields as in the coin list, plus `coinId`. A coin with no price yet is simply absent. |

Headers: `ETag: "mq-…"` (304 with `If-None-Match`) and `Cache-Control: public, max-age=1`.

### `GET /v1/market/coins/{id}`

One coin, **listed or not** (a coin you hold must still have a name after it's delisted). Same coin shape, wrapped: `{"currency": "USD", "coin": {…}}`. Fixture: [`market_coin_v1.json`](../tests/fixtures/contract/market_coin_v1.json). Unknown id → `404 NOT_FOUND`; an id longer than 64 characters → `422`.

### `GET /v1/market/coins/{id}/chart?range=…` (Phase 5)

A coin's price history for one range: **closed buckets only**, oldest first, at most 366 points. Fixture: [`market_chart_v1.json`](../tests/fixtures/contract/market_chart_v1.json).

| `range` | Covers | `resolution` (bucket) | Points |
| --- | --- | --- | --- |
| `LIVE` | the last hour | `1m` | ≤ 60 |
| `1D` (default) | 24 hours | `5m` | ≤ 288 |
| `7D` | 7 days | `1h` | ≤ 168 |
| `1M` | 30 days | `4h` | ≤ 180 |
| `1Y` | 365 days | `1d` | ≤ 365 |
| `ALL` | since the coin's first day | `1d`, `2d`, `7d`, `14d` or `30d`: the smallest that fits 366 points | ≤ 366 |

| Field | Type | Meaning |
| --- | --- | --- |
| `coinId`, `currency`, `range`, `resolution` | text | As above. `currency` is always `USD` for now. |
| `from` / `to` | time | The first bucket's start (included) and the last closed bucket's end (excluded). |
| `nextUpdateAt` | time | When the next bucket will be in the chart. Asking before then returns the same chart (and a `304` with the ETag). |
| `points[].time` | time | The bucket's **start**. |
| `points[].open/high/low/close` | text | Money, as everywhere. A line chart draws `close`. |
| `points[].volume` | text or null | How much traded, in the coin itself. `null` when the source doesn't report sizes (CoinGecko-only coins, the simulated market). |

- A bucket in which nothing traded is either **absent** or present as a **flat point with `volume` "0"** (open = high = low = close = the last price; Coinbase reports quiet minutes this way). Never draw a drop to 0: draw a line across, or leave a gap.
- **The last point is up to one bucket old** (up to 5 minutes for 1D, a day for 1Y). Append the live price from the stream after it, as the apps' live chart already does.
- Unknown coin: `404 NOT_FOUND`. A range not in the table (`1d` in lower case included): `422`. A delisted coin keeps its history.
- `Cache-Control: public, max-age` is at most 60 s and never past `nextUpdateAt`; then revalidate with `If-None-Match`.
- History may get **better** without a new bucket: the server replaces its own minutes with the exchange's every 5 minutes, and fills history on a new server's first run. A refetch after `nextUpdateAt` picks that up.

### `GET /v1/ws`: the live stream (Phase 4, WebSocket)

Live prices for the coins on screen, at the phone's pace (1 s / 2 s / 5 s), with a snapshot on every subscribe and `stale` pushed. No login. Everything is in [docs/STREAM_PROTOCOL.md](STREAM_PROTOCOL.md): messages, errors, close codes and what the phone does after each, limits, reconnecting. Fixtures, one per message type: [`stream_hello_v1.json`](../tests/fixtures/contract/stream_hello_v1.json), [`stream_snapshot_v1.json`](../tests/fixtures/contract/stream_snapshot_v1.json), [`stream_quotes_v1.json`](../tests/fixtures/contract/stream_quotes_v1.json), [`stream_heartbeat_v1.json`](../tests/fixtures/contract/stream_heartbeat_v1.json), [`stream_error_v1.json`](../tests/fixtures/contract/stream_error_v1.json), [`stream_pong_v1.json`](../tests/fixtures/contract/stream_pong_v1.json), [`stream_closing_v1.json`](../tests/fixtures/contract/stream_closing_v1.json) (kept equal to a real session by `tests/test_stream_live.py`).

A quote in the stream has exactly the fields of a quote in `GET /v1/market/quotes`, and `seq` is the same numbering.

### `GET /v1/fx[?date=YYYY-MM-DD]` (Phase 6A)

The European Central Bank's reference rates in force on a day (default: the newest). Fixture: [`fx_v1.json`](../tests/fixtures/contract/fx_v1.json).

```json
{"base": "USD", "date": "2026-12-11", "rates": {"EUR": "0.92421", "GBP": "0.77177", "JPY": "161.2", "USD": "1"},
 "stale": false, "source": "European Central Bank reference rates, via Frankfurter"}
```

| Field | Meaning |
| --- | --- |
| `rates` | 1 USD = rate × currency, as money text. Always contains `"USD": "1"`. A currency with no rate yet is absent. |
| `date` | The ECB business day the rates were published. On a weekend or holiday, the last business day before (Friday's on Sunday). `null` when the server has no rates at all. |
| `stale` | The newest rates are more than 5 days old: the server can't reach its source. Still usable; say so quietly. |

- **Showing a price in the chosen currency:** `price × rates[currency]`, then format with that currency's symbol and digits (JPY has none). Before Phase 6A both apps formatted the USD number with the other currency's symbol: 7 % too high in EUR, 28 % in GBP.
- Rates change once per business day: `Cache-Control: public, max-age=3600` (a date a week back or older: a day), ETag / `304`. Fetch at launch and when the currency setting changes; don't poll.
- A future `date`: `422`.

---

## Accounts

Signing in is optional: the market works without it. From Phase 6 an account keeps the watchlist, portfolio and alerts.

| Call | Body | Answer |
| --- | --- | --- |
| `POST /v1/auth/register` | JSON `{name, email, password}` | `201` + account · `409 EMAIL_TAKEN` · `429` (10/min per IP) |
| `POST /v1/auth/login` | **form** `username=<email>&password=…`; header `X-Installation-ID: <uuid>` (Phase 7B, optional) | `200 {access_token, token_type, expires_in, refresh_token, refresh_expires_in}` · `401` · `429` (20/min per IP, 5/min per email) |
| `POST /v1/auth/refresh` | JSON `{"refresh_token": …}` | `200` new pair; the old refresh token stops working. Reusing an old one ends that login (`401`). |
| `POST /v1/auth/logout` | JSON `{"refresh_token": …}` | `204`, always; also removes that installation's device (no more pushes) |
| `GET /v1/me` | `Authorization: Bearer <access_token>` | `{id, email, name, createdAt}` |
| `PATCH /v1/me` | `{"name": …}` | the account |

**`X-Installation-ID` (Phase 7B):** a UUID the app makes once per installation and keeps (Android: DataStore; iOS: Keychain is NOT right here, it survives reinstalls; use `UserDefaults`). Send it at login: the login is tied to that installation, and logging in on it **ends any older session on it** and removes someone else's device row there (a shared phone never gets the previous person's alerts). A header that isn't a UUID is a `422`; without the header the login works as before, tied to no device.

Token fields are snake_case (the OAuth2 standard names them). Access tokens last 60 minutes, refresh tokens 30 days. Everything under `/v1/me` and `/v1/auth` is `Cache-Control: private, no-store`.

### The watchlist (Phase 6A, login required)

Your starred coins, **in your order**. Every call answers with the whole list ([`me_watchlist_v1.json`](../tests/fixtures/contract/me_watchlist_v1.json) shows the import's answer, a superset):

```json
{"items": [{"coinId": "bitcoin", "addedAt": "2026-12-13T12:00:30.000Z"}, {"coinId": "ethereum", "addedAt": "2026-11-02T09:15:00.000Z"}], "count": 2}
```

| Call | Body | Answer |
| --- | --- | --- |
| `GET /v1/me/watchlist` | | the list |
| `PUT /v1/me/watchlist/{coinId}` | optional `{"position": "TOP" \| "BOTTOM"}` | `201` newly starred (at the end, or the top with `TOP`) · `200` already starred (it keeps its place) · `404` unknown coin · `422 WATCHLIST_FULL` (200 coins) |
| `DELETE /v1/me/watchlist/{coinId}` | | `200`, also when it wasn't starred |
| `POST /v1/me/watchlist/{coinId}/move` | `{"afterCoinId": "ethereum"}` or `{"afterCoinId": null}` (to the top) | `200` · `404` the coin isn't starred · `422 NOT_IN_WATCHLIST` (`afterCoinId` isn't) |
| `POST /v1/me/watchlist/import` | `{"items": [{"coinId": "solana", "addedAt": "…"}, …]}` (≤ 500, the phone's display order) | `200` the list + `imported`, `alreadyThere`, `skipped: [{coinId, reason: UNKNOWN_COIN \| WATCHLIST_FULL}]` |

- **The array's order is the order.** There is no index or position field: after any call, replace your local list with the answer.
- **A drag:** send the coin it now follows, as the phone shows it after the drop (`null` when it's first). Not an index: two phones dragging at once can't renumber each other.
- **Retries are safe:** `PUT` and `DELETE` are idempotent; the import can run twice (the second run imports nothing).
- **At first sign-in:** upload the local stars once with `import`, then use the server's list. Unknown ids are skipped, not fatal.

### Settings (Phase 6A, login required)

| Call | Body | Answer |
| --- | --- | --- |
| `GET /v1/me/settings` | | `{"currency": "USD", "appearance": "SYSTEM", "updatedAt": null}` (the defaults until the first change) |
| `PATCH /v1/me/settings` | only what changed: `{"currency": "EUR"}` | the settings ([`me_settings_v1.json`](../tests/fixtures/contract/me_settings_v1.json)) |

- `currency`: `USD`, `EUR`, `GBP`, `JPY`. `appearance`: `SYSTEM`, `LIGHT`, `DARK` (Android's enum names; iOS maps its lower-case raw values).
- An explicit `null`, another value, or an unknown field: `422`.
- **The tick interval is not here:** it describes the device (a phone on mobile data wants Paused, the tablet on Wi-Fi 1 s), so it stays in DataStore / UserDefaults. The apps may also keep a local appearance override.

### The portfolio (Phase 6B, login required)

The portfolio is a **ledger**: every buy, sale and transfer. Positions, cost basis and profit are computed by the server from it (FIFO), so they never disagree with the history.

| Call | Body | Answer |
| --- | --- | --- |
| `POST /v1/me/portfolio/transactions` | see below | `201` the transaction ([`portfolio_transaction_v1.json`](../tests/fixtures/contract/portfolio_transaction_v1.json)) · `200` the same id and content again (a retry) · `404` unknown coin · `409 TRANSACTION_ID_TAKEN` · `409 INSUFFICIENT_BALANCE` · `422 FX_RATE_UNAVAILABLE`, `PORTFOLIO_FULL` (10,000) |
| `GET /v1/me/portfolio/transactions?coinId=&limit=&cursor=` | | `{items, nextCursor}`, newest first; `limit` ≤ 200 (default 50); pass `nextCursor` back as `cursor` (`null` = last page) |
| `GET /v1/me/portfolio/transactions/{id}` | | the transaction · `404` |
| `PATCH /v1/me/portfolio/transactions/{id}` | only what changed: `amount`, `price`, `fee`, `currency`, `executedAt`, `note` (`null` clears the note) | the transaction · `404` · `409 INSUFFICIENT_BALANCE` |
| `DELETE /v1/me/portfolio/transactions/{id}` | | `204`, also when already deleted · `404` · `409 INSUFFICIENT_BALANCE` |
| `POST /v1/me/portfolio/import` | `{"items": [{id, coinId, amount, buyPrice, currency?, addedAt?}]}` (≤ 1,000) | `{imported, alreadyThere, skipped: [{id, reason}]}` |
| `GET /v1/me/portfolio?currency=` | | positions and totals ([`portfolio_v1.json`](../tests/fixtures/contract/portfolio_v1.json)); default: the settings' currency |
| `GET /v1/me/portfolio/history?range=1D\|7D\|1M\|1Y\|ALL&currency=` | | `{points: [{time, value}], missingPrices, nextUpdateAt, …}` ([`portfolio_history_v1.json`](../tests/fixtures/contract/portfolio_history_v1.json)); default range `1M` |

A transaction:

```json
{"id": "00000000-0000-4000-8000-000000000005", "coinId": "bitcoin", "type": "SELL", "amount": "0.25", "price": "45000",
 "fee": "5", "currency": "EUR", "executedAt": "2026-12-11T15:45:00+01:00", "note": "Took some profit"}
```

- **`id` is made on the phone** (a UUID, when the person taps Save) and kept with the unsent request. A retry after a timeout sends the same id and gets `200` with the stored transaction: never a duplicate. A new transaction needs a new id; a used one (even deleted) is `409 TRANSACTION_ID_TAKEN`.
- **`type`:** `BUY`, `SELL`, `TRANSFER_IN` (coins received: an airdrop, a gift, from another wallet; `price` is what they were worth, `0` for an airdrop). The type and the coin can't be edited: delete and create.
- **Money is text**, ≤ 20 digits before the point and 18 after; `amount` > 0; `price` and `fee` ≥ 0, in `currency`.
- **`executedAt` needs a zone** (`Z` or `+01:00`); not in the future (5 minutes of phone-clock slack), not before 2010-07-01.
- **`INSUFFICIENT_BALANCE`:** the coin's balance would go below zero at **some moment**: a sale of more than you held then, but also a sale back-dated before its buy, or editing / deleting a buy that a later sale needed. `detail` says when and by how much; show it.
- **`usdRate` / `rateDate`** (answer only): the ECB rate of the transaction's currency on its day ("1 USD = 0.92421 EUR"). Entered before that day's rate was published (~16:00 Frankfurt), it holds the previous day's, and the server replaces it within the hour once the day's rate is out.

The portfolio:

- **Costs use each transaction's own day's rate, values use today's.** A euro purchase shown in euros costs exactly what was typed; shown in dollars, what it cost in dollars that day.
- Per position: `amount` (`"0"` once everything is sold), `averageCost` (`null` then), `costBasis` (FIFO, fees included), `realizedPnl`, `price` / `value` / `unrealizedPnl` (`null` without a price), `unrealizedPnlPct` (`null` when the cost basis is 0), `allocationPct`, `change24hPct`, `priceStale`, `transactions`.
- Totals: `value`, `costBasis`, `unrealizedPnl` (+ `Pct`), `realizedPnl`, `totalPnl`, `change24h` (+ `Pct`), and `complete: false` when an open position has no price (the totals leave it out).
- Open positions come first, by value; closed ones last.
- **Money is text, percentages are numbers** (2 decimals, like the market's `change24hPct`).
- `GET /me/portfolio` is computed per request from the live prices: refresh it on the stream's quotes at the phone's pace, or recompute the values on the phone from `amount × price × rate` between fetches.

The history:

- `points[].time` is the moment the value was measured: the **end** of each closed bucket (the coin charts' buckets: `1D` 5 min, `7D` 1 h, `1M` 4 h, `1Y` 1 day, `ALL` 1–30 days). Points start after the first transaction. Append the live value from `GET /me/portfolio` as the last point.
- `missingPrices`: coins held that had no price at some moment; they add nothing there.
- Cached on the server until `nextUpdateAt`, and rebuilt at once after any change to the ledger.

### The import at first sign-in

- Upload the local holdings once; each becomes a `BUY` at `buyPrice` on `addedAt` (or now) with the holding's own id. **`currency`: send `"USD"`** (the default) for holdings saved before the server: the apps showed dollar prices with the chosen currency's symbol, so the typed numbers are dollars.
- iOS has a UUID per holding. Android's ids are numbers: make a UUID per holding once, store it with the holding, and send that (a retried import must send the same ids).
- Safe to repeat: ids already in your ledger count as `alreadyThere` and are left alone (even if edited or deleted since). `skipped` reasons: `UNKNOWN_COIN`, `ID_TAKEN`, `PORTFOLIO_FULL`, `FX_RATE_UNAVAILABLE`, `TOO_OLD`.

### Price alerts (Phase 7A, login required)

"Tell me when Bitcoin goes above €65,000." The server watches every alert against every live price and writes a notification when one fires, within about a second, also while every phone is asleep. (Phase 7B pushes it to the phones and sends it on the open stream.)

| Call | Body | Answer |
| --- | --- | --- |
| `GET /v1/me/alerts` | | `{alerts: [...], limit}` newest first ([`alerts_v1.json`](../tests/fixtures/contract/alerts_v1.json)) |
| `POST /v1/me/alerts` | see below | `201` the alert · `200` the same id and content again (a retry) · `409 ALERT_ID_TAKEN` · `422 ALERTS_FULL` (50), unknown coin, a target that doesn't match the kind |
| `GET /v1/me/alerts/{id}` | | the alert · `404` |
| `PATCH /v1/me/alerts/{id}` | only what changed: `price`, `currency`, `percent`, `repeat`, `status` (`ACTIVE` / `PAUSED`) | the alert · `404` · `422` |
| `DELETE /v1/me/alerts/{id}` | | `204`, whether or not it existed |
| `GET /v1/me/notifications?limit=&cursor=` | | `{notifications, unreadCount, nextCursor}` newest first ([`notifications_v1.json`](../tests/fixtures/contract/notifications_v1.json)); `limit` ≤ 100 (default 30) |
| `POST /v1/me/notifications/{id}/read` | | the notification with `readAt` · `404` |
| `POST /v1/me/notifications/read-all` | | `{marked}` |

An alert:

```json
{"id": "00000000-0000-4000-a000-000000000001", "coinId": "bitcoin", "kind": "PRICE_ABOVE", "price": "65000", "currency": "EUR", "repeat": false}
{"id": "00000000-0000-4000-a000-000000000003", "coinId": "solana", "kind": "CHANGE_UP", "percent": 10}
```

- **Kinds:** `PRICE_ABOVE` / `PRICE_BELOW` take `price` (text, > 0) and `currency` (default: your settings' currency); `CHANGE_UP` / `CHANGE_DOWN` take `percent` (a **number** from 0.01 to 1000; a fall at most 99), the 24 h change. Any other combination is a `422`.
- **A price is judged in the alert's own currency** at today's rate: "above €65,000" stays euros when the dollar moves.
- **`id` is made on the phone**, as for transactions: a retry is a `200` with the stored alert, a used id `409 ALERT_ID_TAKEN`.
- **When it fires:** the first live price at or past the target. A jump over the target in one trade counts ("above 70,000" fires when the price goes 69,900 → 70,300). An alert made while its condition already holds fires within a second.
- **`status`:** `ACTIVE` (watched), `PAUSED`, `TRIGGERED` (a one-time alert that fired: done). A new target or `status: ACTIVE` watches it again.
- **`repeat: true`** fires every time the price comes back to the line, but only after it moved back past it by a margin (0.5 % of the price, 1 point of a percentage): `armed: false` means "fired, waiting for the price to move back". A price wobbling on the line notifies once.
- **Never from stale prices:** only prices that arrive fresh are checked (not the prices loaded after a server restart, not a replay of old trades). After an outage the first fresh price is checked once.
- The coin and the kind can't be edited: delete and create.

A notification:

- `title` and `body` are written by the server, ready to show ("Bitcoin above €65,000" / "BTC is at €65,120.40 (+3.12% in 24 h).": a push notification can't be formatted by the app).
- `data` has the same facts as values, for the app's own list: `alertId`, `alertKind`, `coinId`, `currency`, `target` (text) or `targetPct`, `value` (text, the price that fired it, in `currency`), `change24hPct`, `priceUsd`. Tapping it opens Coin Detail for `coinId`.
- `quotedAt`: when the price that fired it was true (the exchange's time). `alertId` is `null` once the alert is deleted; the notification stays.

### Devices and push (Phase 7B, login required)

Where you're logged in, and where price alerts are pushed (FCM; on iOS FCM goes through APNs).

| Call | Body | Answer |
| --- | --- | --- |
| `GET /v1/me/devices` | | `[...]` most recently seen first ([`me_devices_v1.json`](../tests/fixtures/contract/me_devices_v1.json)) |
| `PUT /v1/me/devices/{installationId}` | `{platform, pushToken, appVersion, osVersion, locale, timeZone}` | `200` the device · `422` |
| `DELETE /v1/me/devices/{installationId}` | | `204`, always (also for ids that aren't yours) |

- **Send the PUT** after every login, on every app start, and whenever FCM gives a new token (`onNewToken` / `messaging(_:didReceiveRegistrationToken:)`). It's idempotent, and it keeps `lastSeenAt` fresh: devices not seen for **60 days** are removed.
- `platform`: `ANDROID` or `IOS`. `pushToken`: the FCM registration token, or `null` = this device gets no pushes (notifications turned off). `locale` is language-region (`en-PK`); `timeZone` an IANA name (`Asia/Karachi`). Unknown fields are a `422`.
- **One installation per token, one person per installation:** a token registered by another installation moves here; the same installation PUT by another person becomes theirs. The token itself is never sent back (`hasPushToken`).
- A token FCM reports as dead (app uninstalled) is removed from its device by the server.

**What a push looks like:**

| | One alert | Several in the same second (a crash) |
| --- | --- | --- |
| title / body | the notification's own ("Bitcoin above €65,000" / "BTC is at €65,120.40 (+3.12% in 24 h).") | "3 price alerts" / "Bitcoin below $60,000 · Ethereum below $3,000 · Solana below $120 and 2 more" |
| `data` (all text) | `type: "alert"`, `notificationId`, `coinId`, `alertId` | `type: "alerts"`, `count`, `notificationId` (the newest) |
| Android channel | `price_alerts` (create it in the app: "Price alerts", importance high) | same |
| collapse key | `alert-<alertId>`: the next firing of a repeating alert **replaces** the previous one on the phone | `alerts-<newest id>` |

- **Tap:** `type: alert` opens Coin Detail for `coinId`; `type: alerts` opens the notifications screen. Then mark it read (`POST /v1/me/notifications/{id}/read`).
- **Pushes are "at least once":** in rare cases (a worker dies after FCM accepted) the same push is sent twice. The collapse key makes the phone show it once.
- **Only fresh alerts are pushed:** a push not delivered within 10 minutes is given up (the alert is old news; the notification stays in the list). FCM itself keeps an undelivered push for at most 1 hour (phone off).
- **Logged out / no device:** nothing is pushed; the notification is still in `GET /v1/me/notifications`.
- **While the app is open,** the stream's `alert` message brings the same notification at once ([STREAM_PROTOCOL.md](STREAM_PROTOCOL.md)); the app can show it in-app and ignore the push that follows (same `notificationId`).

---

## For the app phases (7A)

- Decode money with an exact type: `BigDecimal(text)` / `Decimal(string: text)`. Android's domain keeps `Double` for drawing; convert there, not in the DTO.
- Test the DTOs against all the fixtures, including `market_coins_future.json` (unknown fields, every nullable field null).
- The apps' existing seed DTOs are snake_case and flat (`current_price`); the server's are camelCase with a nested `quote`. New DTOs, same mappers' job: `toCoin()` and `toQuote()`.
- `stale` (Phase 3): decode it with a default of `false`, so older fixtures still decode, and show a stale price as old rather than live.
- Charts (Phase 5): decode `market_chart_v1.json`, including its `null` volume. The Live chart starts from `range=LIVE` and then appends stream quotes; 1D / 7D / 1M / 1Y replace today's seed-based `7D` view.
- The stream (Phase 4): decode its seven message types from the `stream_*_v1.json` fixtures; ignore unknown `type`s and fields. Snapshot replaces, quotes apply. Paused = `unsubscribe`.
- The portfolio (Phase 6B): decode `portfolio_transaction_v1.json`, `portfolio_v1.json`, `portfolio_history_v1.json`. The holding editor becomes a transaction editor (Buy / Sell / Transfer in, fee, currency, date); Room / SwiftData keep the transactions as the offline copy, and unsent creates keep their ids. Money from the API is `BigDecimal` / `Decimal`; percentages are plain numbers.
- Your data (Phase 6A): decode `me_watchlist_v1.json`, `me_settings_v1.json`, `fx_v1.json`. Android's watchlist becomes the server's order (newest first is available with `"position": "TOP"`); iOS's `sortIndex` is set from the array index after each answer.
- Price alerts (Phase 7A, used by the apps' 7B): decode `alerts_v1.json` and `notifications_v1.json`. The alerts screen creates with a phone-made id; show `armed: false` as "waiting for the price to move back"; a notification's `data.coinId` opens Coin Detail.
- Devices and push (Phase 7B): make and keep an installation id; send it as `X-Installation-ID` at login; `PUT /v1/me/devices/{id}` after login, on start and on a new FCM token; create the `price_alerts` channel; route taps by `data.type`; de-duplicate the push and the stream's `alert` by `notificationId`. Decode `me_devices_v1.json`.
- Symbols and names change (Render's `RNDR` became `RENDER` in Phase 3's first catalogue refresh). Key everything by `id`.
