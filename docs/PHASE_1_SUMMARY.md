# Phase 1 Summary: Foundation, Accounts and the Coin Catalogue

## 🎯 Phase Goal

Stand up the async backend and put the apps' market on it:
- the foundation and accounts, ported from FlagKit;
- **one rule for money** (exact decimals in the database, in Python and on the wire), written and tested before any phase needs to add money up;
- the apps' own 32 coins in PostgreSQL, served by a **public, cacheable** `GET /v1/market/coins`;
- a written contract with example bodies that the apps will decode in 7A.

No live prices yet: every price is the seed's. Phase 2 makes them move.

## 🧱 What Was Implemented

**Foundation (ported from FlagKit):**
- config, the async engine (UTC sessions), the error shape with `requestId`, the plain-ASGI request middleware, logging, the injectable clock;
- JWT access tokens + rotating refresh tokens with reuse detection, Argon2 in a thread behind a semaphore, the database rate limiter for login and sign-up;
- documented error responses in `/openapi.json`, NUL characters as 422, 405 with a full `Allow`; `/health` and `/ready`.
- Left out on purpose: projects, roles, client keys (no dashboard here); Redis and tracing (Phases 2 and 8).
- **One prefix, `/v1`, for everything** (FlagKit had two). Caching is decided by path in the middleware: `/v1/me…` and `/v1/auth…` are `private, no-store` (whole path segments only: `/v1/meteor` isn't private); the market routes set `public, max-age=5` themselves.

**Money (`app/domain/money.py`, `app/schemas/common.py`, `app/models/base.py`):**
- `Money = NUMERIC(38, 18)` for every money column: 20 digits before the point, 18 after (an ERC-20 token's smallest unit).
- `decimal_to_text()`: the shortest exact text (`"67240.5"`, `"0.0000241"`, `"1324500000000"`), never an exponent, `-0` → `"0"`, NaN/Infinity refused.
- `parse_decimal_text()`: plain digits only; JSON numbers, exponents, `+1`, `1.`, `.5`, leading zeros, more than 20/18 digits all refused with a message.
- **The 28-digit trap, found while writing it:** `Decimal.normalize()` rounds to Python's default context (28 significant digits), so a full 38-digit NUMERIC value came back as `…890.12345679`. All money operations now use `MONEY_CONTEXT` (precision 80). A test shows the trap itself and the fix.
- Pydantic types: `DecimalText` (out), `SignedDecimalText` (out, for Phase 6's profit/loss), `DecimalTextIn` (in, used from Phase 6). `/openapi.json` documents them as strings with a pattern.

**Our own camelCase rule:** Pydantic's `to_camel` turns `change_24h_pct` into `change24HPct` and `sparkline_7d` into `sparkline7D` (the trap the iOS app's `CoinDTO` warns about in Swift). `camel_case()` capitalises only parts that start with a letter: `change24hPct`, `volume24h`, `sparkline7d`.

**The catalogue (new):**
- `coins`: text id (`bitcoin`, checked by a CHECK constraint: lower-case, digits, dashes, ≤ 64), symbol, name, rank (nullable, not unique), market cap, 24 h volume, circulating and total supply (nullable), all-time high, `sparkline_7d DOUBLE PRECISION[]`, `is_listed`, timestamps. CHECKs: no negative amounts, rank ≥ 1.
- `quotes_latest`: one row per coin: price (`> 0`), `change_24h_pct`, `source`, `quoted_at` (when the price was true).
- The seed (`app/data/coins_seed.json`): the iOS app's file (money as text) with **Android's SHIB sparkline** (see Findings). `load_seed_file()` checks the apps' CoinSeedTest rules: unique ids, ranks exactly 1..N, price > 0, all-time high ≥ price, circulating ≤ total, ≥ 2 sparkline points, the sparkline ends at the price, not one repeated number.
- `seed_market()`: one transaction, `INSERT … ON CONFLICT DO NOTHING` for coins and quotes: re-running it never puts an old price back (from Phase 2 the ingester owns prices).

**Market API:**
- `GET /v1/market/coins`: `{currency: "USD", coins: [...]}`, listed coins by rank (NULLS LAST, then id), each with a nested `quote` (or `null`). ONE SQL statement (`coins LEFT OUTER JOIN quotes_latest`).
- `GET /v1/market/coins/{id}`: `{currency, coin}`, listed or not; 404 `NOT_FOUND`; > 64 characters → 422.
- Content ETag `"mk-<sha256 of the canonical JSON>"`, `If-None-Match` → 304 (weak tags, lists and `*` too), `Cache-Control: public, max-age=5` on both.

**Contract (`docs/API_CONTRACT.md`, `tests/fixtures/contract/`):** `market_coins_v1.json`, `market_coin_v1.json`, `error_not_found_v1.json` (exactly what the server sends; regenerated only on purpose with `UPDATE_CONTRACT=1`) and the hand-written `market_coins_future.json` (unknown fields + every nullable field null).

**Seed script:** `python -m scripts.seed_demo_data`: the 32 coins + `demo@cryptotracker.app` ("Demo Trader", password `DEMO_USER_PASSWORD`). Running it twice changes nothing.

**Setup:** git repo (`main`, local identity Faheem Akram, no commits yet), `.venv` (Python 3.15), PostgreSQL role `cryptotracker_api_user` with `cryptotracker_db` and `cryptotracker_test_db`, `.env` (chmod 600: database URLs, JWT secret, demo password). One migration (`de63f86ae408`), checked with upgrade → downgrade → upgrade and `alembic check`.

**Tests:** 109, against a real PostgreSQL test database:

| File | Tests |
| --- | --- |
| test_auth.py | 15 (ported) |
| test_errors_and_health.py | 9 (ported, cache rules rewritten) |
| test_money.py | 51 (incl. 2 Hypothesis properties over every storable amount) |
| test_market_seed.py | 12 |
| test_market_api.py | 18 |
| test_contract.py | 4 |

**Mutation check** (each rule broken on purpose, the suite must fail): 15 of 16 caught. The survivor (`part.capitalize()` instead of `part[0].upper() + part[1:]` in `camel_case`) is equivalent: our field names are already lower-case. The mutation that matters, going back to Pydantic's `to_camel`, fails 5 tests.

**Live check (dev server, port 8016):** the list: 200, 32 coins, 17,518 bytes, `public, max-age=5`; again with its ETag: 304, 0 bytes; SHIB `{"price": "0.0000241", …}`; unknown coin: 404 in the one shape; the demo account logs in, `/v1/me` is `private, no-store`; `/ready` ok. Warm timings from a client on the same Mac: **200 p50 2.39 ms / p99 2.89 ms, 304 p50 2.23 ms / p99 3.37 ms**.

## 🔍 Findings

1. **iOS's SHIB sparkline is still the flat one.** Comparing the two apps' seeds number by number: every value is identical except SHIB's 7-day series, which on iOS is 24 copies of `2.41e-05`. Android's docs describe exactly this as a bug (rounded to 3 significant figures, so the simulated ticker measured a volatility of zero and SHIB never moved) and rebuilt it at 7 figures. The server uses Android's series, and the seed check now refuses a flat week. iOS 7A replaces the bundled seed with the server anyway; worth knowing if anyone looks at SHIB on iOS before then.
2. **The 28-digit trap** (above): found while writing the formatter, proven by a test.
3. **Pydantic's `to_camel` and digits** (above): found before the first test, on the first field with a digit in it.
4. **A 304 isn't cheaper for the server here.** It saves the phone 17.5 KB, but the server still runs the query and builds the body to hash it (2.23 vs 2.39 ms). Phase 2 builds the list once per market change and keeps it (FlagKit's snapshot lesson), which is what makes a 304 nearly free.
5. **No gzip yet:** the list is 17.5 KB of JSON. Left for Phase 2's prepared snapshot (gzip once, like FlagKit), instead of Starlette's GZip middleware, which keeps the same strong ETag for two different byte sequences.

## 🧠 Backend Concepts Demonstrated

1. **Exact money end to end:** NUMERIC in the database, `Decimal` in Python, text on the wire, formatting on the phone.
2. **Decimal precision contexts:** creation is exact, operations round to the context.
3. **Property-based testing** of a format: every storable amount must survive text → Decimal → text unchanged and with one spelling.
4. **Stable natural keys:** a text id the whole ecosystem uses, never the symbol, never deleted (delisted instead).
5. **Coin vs Quote:** split by how often they change, the same split as the apps' domain.
6. **Public vs private HTTP caching,** decided by path in one place.
7. **Content-hash ETags that don't depend on the request time.**
8. **A contract kept honest by tests:** fixtures equal to real output, plus a "future" fixture for tolerant readers.
9. **Idempotent seeding that never overwrites a newer owner's data.**

## 🔄 Data Flow

**Seeding:** `scripts.seed_demo_data` → `load_seed_file()` (parse money text with `parse_decimal_text`, upper-case symbols, check every rule; a broken seed loads nothing) → `seed_market()`: one `INSERT … ON CONFLICT DO NOTHING RETURNING id` for coins, one for quotes (quoted at `clock.utc_now()`), COMMIT.

**A phone opens the market:** `GET /v1/market/coins` → middleware (request id) → `MarketService.list_coins()`: one SELECT (coins LEFT JOIN quotes_latest, listed, by rank) → `CoinResponse` per row (`Decimal` → text by `DecimalText`) → `model_dump(by_alias=True)` → canonical JSON hash = ETag → matches `If-None-Match`? 304 : 200 → `Cache-Control: public, max-age=5` → middleware logs `GET /v1/market/coins 200 2.4ms`.

## 📁 Important Files

| File | What |
| --- | --- |
| `app/domain/money.py` | the money rules: parse, format, the 28-digit context |
| `app/schemas/common.py` | `camel_case`, `DecimalText` / `DecimalTextIn`, `UtcDateTime` |
| `app/models/base.py` | `Money = NUMERIC(38, 18)` |
| `app/models/coin.py` | `coins` and `quotes_latest`, why ids are text and never change |
| `app/services/market_seed.py` | loading and checking the seed, the SHIB story |
| `app/services/market_service.py` | the one-statement market query |
| `app/api/routes/market.py` | ETag / 304, public caching |
| `app/core/middleware.py` | which paths are private |
| `app/data/coins_seed.json` | the starting market |
| `docs/API_CONTRACT.md`, `tests/fixtures/contract/` | the contract with the apps |

## 🧩 Important Classes

- **`Coin`, `LatestQuote`:** the catalogue and the latest price.
- **`SeedCoin`, `SeedFileError`:** a checked seed row, and why a seed was refused.
- **`MarketService`:** `list_coins()`, `get_coin()`.
- **`CoinResponse`, `QuoteResponse`, `MarketCoinsResponse`, `MarketCoinResponse`:** the wire shapes.
- **`MoneyFormatError`:** what `parse_decimal_text` raises (a 422 through `DecimalTextIn`).

## 🎤 Interview Notes

- **"How do you send money in a JSON API?"**
  - As a decimal string, parsed into an exact type on both sides. A JSON number becomes a double in most parsers, and `0.1` isn't representable. Exchanges (Coinbase, Kraken) do the same.
  - Formatting (symbol, grouping, decimals) belongs to the client and its locale.
- **"Is Python's Decimal exact?"**
  - Creating one from text is exact. Arithmetic and `normalize()` round to the context's precision, 28 significant digits by default, which is less than NUMERIC(38, 18). Use an explicit context.
- **"How do you identify a coin?"**
  - A stable id (`bitcoin`), never the ticker: tickers change (MATIC → POL) and collide across chains. Never delete a coin users reference; delist it.
- **"Why `public, max-age=5` here and `private, no-store` there?"**
  - Market data is identical for everyone, so shared caches can serve it; a short max-age because prices move. Account data must never be stored by anything between the server and its owner.
- **"How do you stop the API and the apps drifting apart?"**
  - Example bodies generated from the real server, a test that fails when the output changes, and a "future" example the clients must tolerate.

## ✅ Learning Checklist

- [ ] I can explain why `0.1 + 0.2 != 0.3` in a double, and what that would do to a portfolio.
- [ ] I can say what `Decimal.normalize()` does with a 38-digit value under the default context, and why.
- [ ] I can list five strings `parse_decimal_text` refuses, and why each one.
- [ ] I can explain why the coin's id is text and the user's id is a UUID.
- [ ] I know why the list uses LEFT OUTER JOIN and what the phone sees for a coin with no price.
- [ ] I can explain why the same market gives the same ETag at any time of day.
- [ ] I can say which paths are private and where that's decided.
- [ ] I know how to change the wire on purpose (`UPDATE_CONTRACT=1`) and why the test exists.

## 🔮 Future Improvements

- **Phase 2:** the market list built once per change and kept in memory (and gzip once), so a 304 costs microseconds; Redis for the live snapshot; `/ready` reports whether prices are still arriving.
- **Phase 3:** the catalogue refreshed from CoinGecko; renames (MATIC → POL) arrive as new symbols on the same ids.
- **Phase 5:** `sparkline_7d` computed from hourly candles instead of the seed.
- **Phase 6:** money coming IN (`DecimalTextIn`), real currency conversion.
- `?ids=bitcoin,ethereum` on the list, if the watchlist screen ever needs only a few coins.
