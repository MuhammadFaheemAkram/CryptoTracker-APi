# Phase 6B Summary: The Portfolio as a Ledger

Phase 6's second half (the split is in [PHASE_6A_SUMMARY.md](PHASE_6A_SUMMARY.md)). 6A gave each day's exchange rate; 6B builds the portfolio on it.

## 🎯 Phase Goal

Replace the apps' "holdings" with a real ledger:
- **BUY / SELL / TRANSFER_IN** with fee, currency and time; ids made on the phone, so a retried create never buys twice;
- **positions computed on the server:** FIFO lots, cost basis, realized and unrealized profit, average cost;
- **never below zero:** selling more than you hold is `409 INSUFFICIENT_BALANCE`, with a race test that fails without its lock;
- **real currencies:** every transaction keeps its day's rate; `GET /me/portfolio?currency=EUR` converts costs at each transaction's own rate and values at today's;
- **the value over time** (`/history?range=`): the heaviest SQL of the project, cached;
- **the one-time import** of the phone's holdings at first sign-in.

## 🧱 What Was Implemented

**Tables (migration `952af7981274`, `app/models/portfolio.py`):**
- `portfolio_transactions`:
  - columns: id (UUID from the phone), user, coin, type, amount, price, fee, currency, `usd_rate` and `rate_date` (the day's rate it holds), executed_at, note, created / updated / **deleted_at** (soft delete);
  - checks: amount > 0; price and fee ≥ 0 (an airdrop costs 0); known type and currency; note ≤ 500;
  - three partial indexes (`WHERE deleted_at IS NULL`): the ledger in replay order, the list newest first, and recent non-dollar rows for the worker.
- `portfolios`: one row per person with a ledger: **the write lock and the cache version in one row.**

**The arithmetic (`app/domain/ledger.py`, pure):**
- `replay()`: transactions in replay order (time; at the same instant inflows first; then id) → a `Position` per coin with its open lots.
- A sale consumes the oldest lots. A lot sold completely gives up exactly its remaining cost (no dust); a partly sold lot keeps its cost in proportion.
- Fees: part of a buy's cost, deducted from a sale's proceeds.
- `Oversold` at the first sale that takes more than was held **at that moment**. `value_position()`: value, unrealized P/L and %, value 24 h ago.
- All in the 80-digit `MONEY_CONTEXT`.

**The service (`app/services/portfolio_service.py`):**
- **create:**
  - lock;
  - if the id exists: the same content → `200` with the stored row (the version bump is rolled back); different content, someone else's, or deleted → `409 TRANSACTION_ID_TAKEN`;
  - checks: the coin exists, not in the future (5 min of phone-clock slack), not before 2010-07-01, the 10,000 limit;
  - the day's rate (`FX_RATE_UNAVAILABLE` if none is loaded);
  - a sale replays the coin's ledger.
- **update:** only the fields sent; the type and coin are fixed. A new currency or day takes that day's rate. Always replays the coin's ledger.
- **delete:** soft. Idempotent (`204`); an unknown id is `404`. Deleting an inflow replays the ledger.
- **import:** each holding becomes a BUY with the phone's id (default `USD`, see the contract).
  - Ids already yours → `alreadyThere`, even if edited or deleted since.
  - Someone else's → `ID_TAKEN`. Also skipped: unknown coins, past the limit, no rate, too old.
  - Duplicates are counted once; a future `addedAt` becomes now.
- **report(currency):**
  - the live ledger, each transaction's money converted with **its own day's** rates;
  - FIFO;
  - valued at the live price × today's rate.
- **Provisional rates made final** (`refix_provisional_rates`, after every FX refresh):
  - recent non-dollar transactions whose `rate_date` is older than a rate now published for their day get that rate;
  - it locks the people's `portfolios` rows **first**, the order every write uses, so it can't deadlock against a phone.
- **Keyset pagination** on `(executed_at, id)`, with an opaque cursor.

**The history (`app/services/portfolio_history.py`):**
- One SQL statement: the grid of bucket ends; the transactions plus one zero "marker" per (moment, coin); **one running sum per coin** (a window function) = coins held at each moment; one backward index probe for the price; a sum per moment. Python then applies the day's rate.
- Bounded price lookback (1 h / 2 days / 7 days per table). Points start after the first transaction. `missingPrices` lists coins that had no price.
- Cached in Redis until the next bucket closes. The entry is stamped with **the ledger's version + the held coins' candle generations**, and there's one build per key per process.

**Routes (`app/api/routes/portfolio.py`):** `GET /me/portfolio`, `/history`, `/transactions` (+ `/{id}`), `POST /transactions`, `PATCH`, `DELETE`, `POST /import`. The default currency is the one in your settings (6A). Money is text; **percentages are numbers** (like the market's `change24hPct`).

**The worker:** `refresh_fx_job` now ends with the provisional-rate pass ("N rates added, M transactions given their final rate").

## 🔍 Findings

**1. 6A's lesson, applied once too often: a rate probe per transaction.**
The first report query joined every transaction to "the report currency's rate on its day" with a `LATERAL … LIMIT 1` probe (6A's fix for DISTINCT ON). Measured with 10,000 transactions: 0.007 ms × 10,000 = **72 ms** of probes, even for USD, where no rate is needed. A probe is right for 3 lookups and wrong for 10,000. The fix reads the currency's rates **once** (≤ 4,200 rows since 2010, one index range scan) into a `RateTimeline` and looks each day up by binary search in memory. The history uses the same class.

| 10,000 transactions | before | after |
| --- | --- | --- |
| the ledger query (PostgreSQL) | 72.5 ms | **6.7 ms** |
| `GET /me/portfolio` work, USD | 56 ms | **49 ms** |
| `GET /me/portfolio` work, EUR | 109 ms | **56 ms** |

What's left at the limit is Python: turning 10,000 rows into Decimals (~20 ms) and the FIFO replay (~9 ms). Measured on the side: raw asyncpg reading the numbers as text takes 9 ms against 20 for numerics. That isn't worth a special path for a limit case, since a typical ledger (a few hundred rows) takes about a millisecond. Caching positions per ledger version is the next step if it's ever needed (Future Improvements).

**2. Hypothesis found the 28-digit trap in the TEST.**
The property "everything paid = cost still held + cost of what was sold" failed on a random ledger: `-100000009.258405497492320457` vs `…458`. The service was right. The test's own sums ran in Python's default 28-digit context, the trap `app/domain/money.py` warns about. The test now sums in `MONEY_CONTEXT` and says why. A second test pins the service's side: a price with 31 significant digits keeps every digit through a partial sale (Python's default would round it).

**3. A rollback expires every object in the session, the logged-in user too.**
A retried create rolls back its version bump, and the next line read `self.user.id`, which SQLAlchemy tried to reload (lazy IO in async code is a `MissingGreenlet` error), so the request failed with a 500. The service now keeps `user_id` as a plain value. The Android equivalent is holding a Room entity after its transaction ended.

**4. The market's percentages are floats on the wire, and `Decimal(2.41)` isn't 2.41.**
The first fixture said `"change24hPct": "2.410000000000000142108547152020037174224853515625"`. The market sends percentages as JSON numbers, "for display" (Phase 1's decision), and `Decimal(float)` keeps the float's binary error. The rule is now one for the whole API: **money is text, percentages are numbers** with 2 decimals.

**5. A race test that the lock alone makes pass.**
Two phones sell 1 ETH each while 1.5 is held. The test pauses 0.2 s after each balance check, so the other request runs its check in between. With the per-person lock: 201 and 409. With the lock removed (the mutation check): both 201, and the ledger ends at −0.5. Live over HTTP (no pause, two clients): `[201, 409]`, `INSUFFICIENT_BALANCE`.

**6. The mutation check: 35 rules broken on purpose, 35 caught**, after six tests were added for what it found:
- the finding 2 test hid every later mutant (`-x` stops at the first failure): 13 mutants "caught" by the wrong test;
- "same currency: exactly as typed" survived: a guard that only matters when the ECB **revises** a published rate → `test_a_revised_rate_never_changes_what_you_typed`;
- "historical rate, not today's" survived: no test viewed purchases from **different** days in a third currency → `test_dollar_purchases_on_different_days_cost_their_own_days_euros`;
- "pages: no duplicates" survived: one extra row per page still visits every transaction once → page sizes are now checked;
- "bounded lookback" survived: no coin's candles stopped → `test_a_coin_whose_candles_stopped_isnt_priced_from_old_ones`;
- "closed positions out of the totals" survived: it only matters for a closed coin **without** a price → `test_a_closed_position_without_a_price_doesnt_make_the_totals_incomplete`.

**7. The numbers.**

Measured with `scripts/measure_portfolio.py` (10,000 transactions = the limit, 10 years, 32 coins):

| | Result |
| --- | --- |
| `GET /me/portfolio` work, USD / EUR | p50 49 / 56 ms |
| BUY (no replay) / SELL (replays ~312 rows of one coin) | p50 4.7 / 7.3 ms |
| 50 writes of ONE person at the same instant | all committed in 290 ms: **172 writes/s**, serialized |
| history built: 1D / 7D / 1M / 1Y / ALL | 74 / 49 / 46 / 54 / 49 ms (288 / 168 / 180 / 365 / 261 points) |
| history from the cache | ~4 ms |
| 1D minute partitions opened | **4 of 18** (the lookback bound lets PostgreSQL prune) |
| table + indexes | 1.4 MB + 2.4 MB for 10,000 rows |

Live, with `scripts/live_portfolio.py` (real ingester on Coinbase, worker, API, the demo account):

| | Result |
| --- | --- |
| import of 3 holdings / again | 10.4 ms / `imported 0, alreadyThere 3` |
| a retried sale | 201, then 200 with the same body |
| two phones selling the same ETH | `[201, 409]` |
| `GET /me/portfolio` USD / EUR (7 transactions) | p50 1.9 / 2.9 ms |
| its EUR value vs public quotes × `GET /v1/fx` | **0.0000 %** apart |
| history built / cached (7D, 1Y, ALL) | 27 / 27 / 12 ms built; ~2 ms cached; 9 ms rebuilt after a write |

## 🧠 Backend Concepts Demonstrated

- **Event sourcing in miniature:** the ledger is the truth; positions are a reduction of it.
- **FIFO cost basis**, realized vs unrealized profit, fees in cost and proceeds.
- **Invariants over time:** the balance checked at every moment, so an edit or a delete can be refused too.
- **Idempotent creates with client-made ids;** a soft delete keeps the id spent.
- **A per-person lock row that also carries a version** (one upsert); **lock ordering** against deadlocks.
- **Historical vs current exchange rates;** provisional values made final by a background job.
- **Window functions:** one running sum instead of a sum per point; **runtime partition pruning** by bounding a lateral probe.
- **Cache stamps from two sources** (the ledger's version, the candles' generations).
- **Keyset pagination** with an opaque cursor.
- **Choosing per-row probes vs bulk reads** by measuring, both directions (6A and 6B).

## 🔄 Data Flow

```
Phone ─ POST /me/portfolio/transactions {id, type, amount, price, fee, currency, executedAt}
        └► INSERT … ON CONFLICT DO UPDATE portfolios SET version+1   (lock + version)
           ├► id known? same content → 200 (rollback) · else 409 TRANSACTION_ID_TAKEN
           ├► the day's rate from fx_rates → usd_rate, rate_date
           ├► INSERT; a SELL replays the coin's ledger → Oversold? 409 INSUFFICIENT_BALANCE
           └► COMMIT

Phone ─ GET /me/portfolio?currency=EUR
        └► the ledger (one query) + EUR's rates once (RateTimeline)
           → each transaction converted at its day's rate → FIFO replay
           → × live price (Redis snapshot) × today's rate → positions + totals

Phone ─ GET /me/portfolio/history?range=7D
        └► Redis: stamped with ledger version + candle generations? → ready bytes
           else one SQL: grid × coins ⊕ transactions → running sum → price probe → sum per moment
                → × that day's rate → Redis until the next bucket closes

Worker (hourly :17) ─ refresh_fx_job: new ECB rates → refix provisional transactions (portfolios locked first)
```

## 📁 Important Files

| File | Why it matters |
| --- | --- |
| `app/models/portfolio.py` | the ledger, the lock row, why soft delete, why each transaction keeps its rate |
| `app/domain/ledger.py` | FIFO, profit, fees, oversells at any moment (pure) |
| `app/services/portfolio_service.py` | writes, the import, the report in a currency, provisional rates |
| `app/services/portfolio_history.py` | the value over time: the window-function query, the cache stamp |
| `app/services/fx.py` | `RateTimeline`: one currency's rates, looked up in memory |
| `app/api/routes/portfolio.py` | the endpoints, totals, rounding, cursors |
| `scripts/measure_portfolio.py`, `scripts/live_portfolio.py` | the numbers above |
| `tests/test_ledger.py`, `tests/test_portfolio.py` | 53 tests (14 pure + 39 over HTTP, with the race), plus 3 contract tests |
| `tests/fixtures/contract/portfolio_*_v1.json` | what the apps will decode in 7A |

## 🧩 Important Classes

- **`PortfolioTransaction`**, **`Portfolio`**: the tables.
- **`Entry`**, **`Lot`**, **`Position`**, **`Oversold`**, **`PositionValue`**: the arithmetic's types.
- **`PortfolioService`**: one person's ledger; every write locks that person.
- **`TransactionData`**, **`HoldingImport`**, **`ImportResult`**, **`PortfolioReport`**: what flows between routes and service.
- **`PortfolioHistoryService`**: the value history and its cache.
- **`RateTimeline`**: a currency's rates in order, `rate_on(day)`.

## 🎤 Interview Notes

- **"Why a ledger instead of a holdings table?"** A total can't express a sale or an edit's history. Store events, derive state: positions can't disagree with history, and profit is computable.
- **"How do you compute cost basis?"** FIFO lots: sales consume the oldest first; a partial lot keeps cost in proportion; fees go into cost (buy) and out of proceeds (sale). Use exact decimals with enough precision.
- **"How do you stop a double-spend between two devices?"** Serialize one person's writes (lock their row), then validate against the ledger as it stands. Show the race in a test that fails without the lock.
- **"Why can an edit be refused for insufficient balance?"** The invariant is "never below zero at any moment": deleting an old buy or back-dating a sale can break an earlier moment, so validate by replaying.
- **"How do you make creates idempotent?"** The client makes the UUID; a retry with the same id and content returns the stored row (200), different content is a conflict. Keep deleted ids spent.
- **"How do you report a multi-currency portfolio?"** Costs at each transaction's historical rate, values at the current rate. Store the rate each transaction used.
- **"Holdings at every point of a chart, efficiently?"** Merge events and sample points into one timeline and take a running sum per series (a window function): one sort instead of N re-aggregations.
- **"When is a per-row index probe wrong?"** When there are many rows and few distinct keys: read the small table once and look up in memory. Measure; 6A and 6B went opposite ways for the same reason.

## ✅ Learning Checklist

- [ ] I can work FIFO by hand for buy 1 @ 30k, buy 1 @ 40k, sell 1.5 @ 50k.
- [ ] I can explain why the balance is checked at every moment, with an example of a refused delete.
- [ ] I can explain what makes a retried create return 200 and when it's 409.
- [ ] I can explain what the `portfolios` row does in one statement, and why the worker locks it first.
- [ ] I can say which rate a cost uses and which a value uses, and why.
- [ ] I can explain "provisional, then final" for a euro purchase made at 10:00.
- [ ] I can draw the history query's merged timeline and say where "coins held" comes from.
- [ ] I can explain keyset pagination and why the cursor is opaque.

## 🔮 Future Improvements

- **Cache positions per ledger version** (amounts, cost basis, realized per coin): a report would then be a Redis read + valuation, at any ledger size. Worth it only if large ledgers become common.
- **TRANSFER_OUT** (coins sent to another wallet: they leave without a sale or a realized profit), and **other cost methods** (LIFO, average cost) as a per-account setting.
- **A "changes since" sync** (`?changedSince=` including tombstones) for the apps' offline copies; the soft delete already keeps what it needs.
- **Optimistic concurrency on edits** (`If-Match` with an ETag per transaction), so two phones editing the same transaction can't overwrite each other silently.
- **Tax-year reports** (realized P/L per year, per coin) from the same replay.
