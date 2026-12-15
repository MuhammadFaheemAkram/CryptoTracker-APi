# CryptoTracker API Contract

What the Android and iOS apps can rely on. Fields may be **added** at any time; existing ones are never renamed, retyped or removed within `/v1`. Example bodies live in [`tests/fixtures/contract/`](../tests/fixtures/contract/), and `tests/test_contract.py` keeps them identical to what the server really sends.

Version: **v1, Phase 3** (2026-12-14).
- Phase 2 added `GET /v1/market/quotes` and live prices (`source: simulated`).
- Phase 3 added real prices (`source: coinbase` / `coingecko`) and `quote.stale`.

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

## Errors

Every error has one shape ([`error_not_found_v1.json`](../tests/fixtures/contract/error_not_found_v1.json)):

```json
{"detail": "No coin with the id 'bitcoin2'.", "code": "NOT_FOUND", "requestId": "…"}
```

- `code` is for code (switch on it); `detail` is for people and may change wording.
- `VALIDATION_ERROR` adds `errors: [{field, location, message}]`.
- `requestId` is also in the `X-Request-ID` header. Show or log it: it finds the request in the server logs.
- `429 RATE_LIMITED` and `503 SERVER_BUSY` carry `Retry-After` (seconds).

Codes in Phase 1: `VALIDATION_ERROR`, `UNAUTHORIZED`, `FORBIDDEN`, `NOT_FOUND`, `METHOD_NOT_ALLOWED`, `CONFLICT`, `EMAIL_TAKEN`, `RATE_LIMITED`, `SERVER_BUSY`, `INTERNAL_ERROR`. Phase 6A: `WATCHLIST_FULL`, `NOT_IN_WATCHLIST` (both 422).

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
| `POST /v1/auth/login` | **form** `username=<email>&password=…` | `200 {access_token, token_type, expires_in, refresh_token, refresh_expires_in}` · `401` · `429` (20/min per IP, 5/min per email) |
| `POST /v1/auth/refresh` | JSON `{"refresh_token": …}` | `200` new pair; the old refresh token stops working. Reusing an old one ends that login (`401`). |
| `POST /v1/auth/logout` | JSON `{"refresh_token": …}` | `204`, always |
| `GET /v1/me` | `Authorization: Bearer <access_token>` | `{id, email, name, createdAt}` |
| `PATCH /v1/me` | `{"name": …}` | the account |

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

---

## For the app phases (7A)

- Decode money with an exact type: `BigDecimal(text)` / `Decimal(string: text)`. Android's domain keeps `Double` for drawing; convert there, not in the DTO.
- Test the DTOs against all the fixtures, including `market_coins_future.json` (unknown fields, every nullable field null).
- The apps' existing seed DTOs are snake_case and flat (`current_price`); the server's are camelCase with a nested `quote`. New DTOs, same mappers' job: `toCoin()` and `toQuote()`.
- `stale` (Phase 3): decode it with a default of `false`, so older fixtures still decode, and show a stale price as old rather than live.
- Charts (Phase 5): decode `market_chart_v1.json`, including its `null` volume. The Live chart starts from `range=LIVE` and then appends stream quotes; 1D / 7D / 1M / 1Y replace today's seed-based `7D` view.
- The stream (Phase 4): decode its seven message types from the `stream_*_v1.json` fixtures; ignore unknown `type`s and fields. Snapshot replaces, quotes apply. Paused = `unsubscribe`.
- Your data (Phase 6A): decode `me_watchlist_v1.json`, `me_settings_v1.json`, `fx_v1.json`. Android's watchlist becomes the server's order (newest first is available with `"position": "TOP"`); iOS's `sortIndex` is set from the array index after each answer.
- Symbols and names change (Render's `RNDR` became `RENDER` in Phase 3's first catalogue refresh). Key everything by `id`.
