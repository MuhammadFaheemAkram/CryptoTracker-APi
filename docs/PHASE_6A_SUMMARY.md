# Phase 6A Summary: Your Watchlist, Your Settings, Real Currencies

Phase 6 was planned with a split if it grew too big (docs/ROADMAP.md): **6A** (this) is the watchlist, settings and FX rates; **6B** is the portfolio ledger, positions and value history. 6A goes first because the ledger needs each day's FX rate.

## 🎯 Phase Goal

Give a signed-in person their own data on the server, and fix the apps' biggest money bug:
- a watchlist with star / unstar that a retry can't break, in the person's own order (fractional positions, RoamReady's way), and a one-time import of the phone's local stars at first sign-in;
- settings that follow you to a new phone (currency, appearance), while the tick interval stays on the device;
- real currency conversion: the ECB's daily rates, fetched by the worker, served at `GET /v1/fx`, ready for the ledger in 6B. Before this, both apps put a € sign on the dollar price ("reformatted, never re-rated"): 7 % too high in EUR, 28 % in GBP, and 162 times too low in JPY (¥45,623 for a coin worth ¥7.4 million).

## 🧱 What Was Implemented

**Tables (one migration, `a81efc1389f0`, in `app/models/account_data.py`):**
- `watchlist_items`: primary key (user_id, coin_id), so starring twice can't make two rows. `position` is a fractional sort key, `COLLATE "C"` (byte order, like Python). Index (user_id, position, coin_id): "Sara's list in order" is one range scan. Cascade on user delete; RESTRICT on coins (never deleted).
- `user_settings`: the user id is the primary key; currency `USD/EUR/GBP/JPY` and appearance `SYSTEM/LIGHT/DARK`, checked by the database. **No row until the first change** (no row = the defaults), so existing accounts need no backfill.
- `fx_rates`: (quote, day) primary key, rate `NUMERIC(38,18)`, "1 USD = rate × currency"; business days only.

**The order (`app/domain/fractional_index.py`, ported from RoamReady with its 16 tests):**
- base-62 keys between which there is always room: a move writes ONE row;
- `keys_between` bisects a run of new keys, so an import of 32 coins gets keys of ≤ 3 characters.

**The watchlist (`app/services/watchlist_service.py`, `app/api/routes/watchlist.py`):**
- `GET /v1/me/watchlist`; `PUT /{coinId}` (201 new, 200 already starred); `DELETE /{coinId}` (200 even when not starred); `POST /{coinId}/move {"afterCoinId": … | null}`; `POST /import`.
- **Every answer is the whole list, in order, with no sort keys.** The phone replaces its copy: no delta logic on two platforms, and no phone ever compares sort keys (byte order vs locale order is a trap).
- **New stars go to the end** (iOS's behaviour); `{"position": "TOP"}` gives Android its newest-first. The two apps disagreed; the server settles it once.
- **One writer per person:** every change starts with `SELECT … FROM users WHERE id = … FOR UPDATE`.
- **Rebalancing:** a move that finds no room (two equal keys) or would make a key longer than 24 characters re-keys the list in its current order; only changed rows are written.
- **Import:** the phone's order, after the server's own stars; already starred → kept in place (`alreadyThere`); unknown ids and coins past the limit → `skipped` with a reason, the rest still imported; duplicates counted once; a phone clock in the future becomes now. Idempotent.
- A limit of 200 coins (`WATCHLIST_FULL`); `NOT_IN_WATCHLIST` for a move after an unstarred coin.

**Settings (`app/services/settings_service.py`, `app/api/routes/settings.py`):**
- `GET /v1/me/settings`: the row, or the defaults with `updatedAt: null` (no write on read).
- `PATCH`: only the fields sent, one `INSERT … ON CONFLICT DO UPDATE` that sets only those columns. Two phones changing different fields at once both win. An explicit `null`, an unknown currency, a device setting (`tickInterval`): 422.
- `updatedAt` from our own clock (one clock per fact, Phase 5's lesson).

**FX (`app/integrations/frankfurter.py`, `app/services/fx.py`, `app/api/routes/fx.py`):**
- **Frankfurter** (`api.frankfurter.dev/v1`, the ECB's reference rates, free, no key). Numbers parsed as `Decimal`. A range starting in the future answers 404, treated as "nothing new"; a range starting on a weekend also returns the Friday before, which the client drops.
- **The worker**, hourly at :17 and at start (`refresh_fx_job`): asks for the days after the newest one stored; the first run loads everything since July 2010 in one call. When "tomorrow" can't have rates yet, there is no call at all. Upsert that writes only a changed rate. Runs whatever `MARKET_FEED` says (the simulated market is in USD too); failures are logged and the last rates stay.
- **The rate for a day = the last one published on or before it** (Friday's on a Sunday): one backward index probe per currency (`LATERAL … ORDER BY day DESC LIMIT 1`).
- **`GET /v1/fx[?date=]`** (public): `{"base": "USD", "date", "rates": {"USD": "1", "EUR": "0.93171", …}, "stale", "source"}`. ETag / 304; `max-age` 1 hour (a week-old date or older: a day). `stale` when the newest rate is more than 5 days old. A future date: 422.

## 🔍 Findings

**1. The textbook "latest row per group" query sorted the whole table on every request.**
`SELECT DISTINCT ON (quote) … WHERE day <= :day ORDER BY quote, day DESC` is how most people write "each currency's latest rate". Live, with 16 years of rates (12,648 rows), `GET /fx` took **12.6 ms** when every other endpoint took 2, and its `304` was just as slow (the body is built before the ETag is compared). EXPLAIN: a sequential scan and a **sort of all 12,648 rows** (9.7 ms). The primary key is (quote ASC, day ASC); "quote ASC, day DESC" is neither that order nor its exact reverse, so the index couldn't serve it. The fix asks each currency separately: `LATERAL (… WHERE quote = q.quote AND day <= :day ORDER BY day DESC LIMIT 1)`: three backward index probes, **0.057 ms** (170×). `GET /fx` dropped to **2.0 ms**. A test runs EXPLAIN with sequential scans off and fails on any Sort node (checked against the old query: it fails). The docstring had claimed the index was used; the measurement said otherwise.

**2. The two apps disagreed on where a new star goes.**
Android sorts its watchlist newest first (`ORDER BY added_at DESC`); iOS appends at the end (`sortIndex = max + 1`) and lets you drag. With one server list, one rule: the person's order, new stars at the end, and an optional `"position": "TOP"` for a phone that wants newest first.

**3. Frankfurter moved, and `httpx` doesn't follow redirects.**
The address in most tutorials, `api.frankfurter.app`, now answers `301` to `api.frankfurter.dev/v1`. `httpx` doesn't follow redirects by default; following one silently to a host we didn't choose would be worse. The base URL is a setting, pointed at the new address.

**4. The real API's ranges have two quirks, both handled and tested.**
Checked live: a range starting on a Saturday also returns the Friday before (dropped by the client: "from start" means from start); a range starting today or later returns `404 {"message": "not found"}` (read as "nothing new yet", not an error).

**5. A Python class field can shadow its own type.**
`date: date | None` inside a Pydantic model fails at import: in the class body, `date` is already the field when the annotation is evaluated. `import datetime as dt` and `date: dt.date | None`.

**6. The numbers, live (the real worker and API, the demo account, `scripts/measure_account_data.py`):**

| | Result |
| --- | --- |
| FX first run | **12,648 rates** (2010 → today, 3 currencies) in **1.9 s**, one call |
| FX hourly run, nothing new | 0.04 s, no rows |
| Import of 32 coins | 10–11 ms; again: 0 imported, 32 `alreadyThere` |
| `GET /me/watchlist` (32 coins, 1.9 KB) | p50 1.9 ms, p99 2.5 ms |
| `PUT` star (already starred: lock + read) | p50 2.4 ms |
| `POST` move | p50 3.0 ms, p99 4.5 ms |
| 40 concurrent moves from two phones | all 200; the list still holds 32 distinct coins |
| `PATCH` / `GET` settings | p50 3.1 / 2.2 ms |
| `GET /fx` (after the fix) / its `304` | p50 2.0 / 1.95 ms |
| Our BTC in EUR (USD × ECB rate) vs Coinbase's own BTC-EUR market | **0.24 % apart** |

The last line is the point of the phase: the old "€ sign on the dollar price" was 7 % off; a daily reference rate is a quarter of a percent off, because the EUR market moves during the day and the ECB fixes its rate once.

**7. The mutation check:** 29 rules broken on purpose, one at a time (scratchpad `mutate_ct6a.py`, each pytest run capped at 120 s); 28 caught at first. The survivor, "drop the Friday before a weekend start", was harmless in the full flow (re-sending Friday's identical rate writes nothing), but the client's promise ("days from `start`") deserved its own test. 29/29.

## 🧠 Backend Concepts Demonstrated

- **Idempotency by design:** `PUT /watchlist/{coinId}` with the coin id in the primary key; `DELETE` that succeeds when there is nothing to delete; an import that can run twice.
- **Fractional indexing:** an order where a move writes one row; rebalancing only when keys grow.
- **Per-user serialization with a row lock** (`SELECT … FOR UPDATE` on the user), instead of a table lock or optimistic retries.
- **Partial updates with an upsert** that sets only the sent columns: concurrent changes to different fields both survive.
- **Lazy rows:** no settings row until the first change; defaults in one place.
- **Reference data from an external source:** incremental fetches from a bookmark (the newest day), a one-call backfill, "nothing yet" vs "failed", staleness.
- **"Latest row per group" done right:** `LATERAL … LIMIT 1` against the index vs `DISTINCT ON` with a sort; EXPLAIN as a test.
- **Public, cacheable reference data** (ETag, `max-age` by how often it can change) vs private data (`private, no-store`).

## 🔄 Data Flow

```
ECB (16:00 Frankfurt, business days) ─► Frankfurter ─► worker refresh_fx_job (hourly :17)
                                                         └► fx_rates (quote, day, rate)   upsert, changed rows only
Phone ─ GET /v1/fx[?date] ─► 3 backward index probes ─► {"USD": "1", "EUR": "0.93171", …}, ETag, max-age 1 h
        the phone shows price × rate with the currency's symbol

Phone (signed in) ─ PUT/DELETE/move/import /v1/me/watchlist ─► lock the user's row
                     ─► fractional key (key_between / keys_between, rebalance if needed) ─► the whole list, in order
Phone ─ PATCH /v1/me/settings {"currency": "EUR"} ─► INSERT … ON CONFLICT DO UPDATE SET currency ─► every phone gets EUR
```

## 📁 Important Files

| File | Why it matters |
| --- | --- |
| `app/models/account_data.py` | the three tables, and what syncs vs what stays on the device |
| `app/domain/fractional_index.py` | the sort keys (from RoamReady) |
| `app/services/watchlist_service.py` | star, unstar, move, import; the lock; rebalancing |
| `app/services/settings_service.py` | defaults without a row; partial upserts |
| `app/integrations/frankfurter.py` | the ECB's rates, Decimal, the 404 and weekend quirks |
| `app/services/fx.py` | refresh from the newest day; the rate on a day (LATERAL) |
| `app/api/routes/watchlist.py`, `settings.py`, `fx.py` | the endpoints |
| `app/worker/__init__.py` | `refresh_fx_job` |
| `scripts/measure_account_data.py` | the live numbers above |
| `tests/test_watchlist.py`, `test_settings.py`, `test_fx.py`, `test_fractional_index.py` | 61 tests (366 in all), plus 3 contract tests |
| `tests/fixtures/contract/me_watchlist_v1.json`, `me_settings_v1.json`, `fx_v1.json` | what the apps will decode in 7A |

## 🧩 Important Classes

- **`WatchlistItem`, `UserSettings`, `FxRate`**: the tables.
- **`WatchlistService`**: one person's list; every write locks that person.
- **`ImportItem` / `ImportResult`**: what the phone sent, and what happened to each coin.
- **`SettingsService`**: read with defaults, upsert only what changed.
- **`FrankfurterClient`**: one call for any range; `FxSourceError`.
- **`FxRates`**: the rates in force on a day, the day they were published, `is_stale()`, `rate(currency)` (6B's ledger will use it).

## 🎤 Interview Notes

- **"How do you make 'add to favourites' safe to retry?"** Make the thing's identity the key: `PUT /watchlist/{coinId}`, primary key (user, coin). The second request finds the row and returns 200. `DELETE` returns success when there's nothing to delete.
- **"How do you store a user-defined order?"** Not integers (a move renumbers everything). Fractional keys: a move writes one row; rebalance only when keys get long. Sort with byte collation, and don't expose the keys to clients.
- **"Two devices change the same list at once?"** Lock the owner's row for the write: per-user serialization, no table lock, no retries. Every answer is the full list, so each device converges.
- **"How do you convert currencies in a money app?"** A dated reference rate (ECB), stored per business day, "the last rate on or before the day", stored as decimals. Every transaction will keep its own day's rate (6B), so history doesn't change when today's rate does.
- **"Latest row per group, fast?"** `DISTINCT ON` is concise, but it can sort the whole table; a `LATERAL` subquery with `ORDER BY … LIMIT 1` per group walks the index. Measure, and pin the plan in a test.

## ✅ Learning Checklist

- [ ] I can explain why star is `PUT /{coinId}` and not `POST`.
- [ ] I can compute a key between two keys, and say when the list is rebalanced.
- [ ] I can explain why the API never sends the sort keys.
- [ ] I can explain what `SELECT … FOR UPDATE` on the user row prevents, and what it costs.
- [ ] I can write an upsert that changes only the columns sent.
- [ ] I can explain why there is no settings row until the first change.
- [ ] I can explain "the rate on or before a day" and why weekends need it.
- [ ] I can read the two EXPLAINs of finding 1 and say why one sorts.

## 🔮 Future Improvements

- **More currencies** (the ECB publishes ~30): one tuple in `account_data.py` and a migration for the check constraint.
- **Intraday rates** for a precise "now" value (a paid source, or a crypto exchange's EUR pairs: Coinbase's BTC-EUR was 0.24 % from our daily conversion).
- **A watchlist ETag** if phones poll it: today it's fetched at launch and after each change.
- **Server-sent watchlist changes** to a signed-in phone over the stream (Phase 7 adds `auth` to the WebSocket), so a star on the tablet appears on the phone at once.
- **Account deletion endpoint** (`DELETE /me`): the cascades are already in place.
