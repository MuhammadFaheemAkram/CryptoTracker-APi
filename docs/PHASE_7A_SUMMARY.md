# Phase 7A Summary: Price Alerts That Fire Once

Phase 7's first half (split like Phase 6). 7A makes the alerts and writes what they say; 7B delivers it (FCM push, the stream's `alert` message).

## 🎯 Phase Goal

"Tell me when Bitcoin goes above €65,000":
- **checked on every price for every person, cheaply:** a sorted index, not a loop over all alerts;
- **fired exactly once,** even when the price jumps over the line between two ticks, even with two leaders, retries or a stale copy;
- **never from stale prices:** no storm of alerts after an outage;
- **repeating alerts that don't spam** when the price wobbles on the line;
- **in the alert's own currency;**
- **written down as a notification** the app can list, ready for 7B to push.

## 🧱 What Was Implemented

**Tables (migration `c12fff3f31df`, `app/models/alert.py`):**
- `price_alerts`:
  - columns: id (from the phone), user, coin, `kind`, `target_price` + `currency` or `target_pct`, `repeat`, `status` (ACTIVE / PAUSED / TRIGGERED), `armed`, `version`, `trigger_count`, `last_triggered_at` / `_value`;
  - checks: a target that matches its kind; a one-time ACTIVE alert is always armed;
  - indexes: your list, `updated_at` (the sync), `(id) WHERE status = 'ACTIVE'` (the paged load).
- `notifications`:
  - columns: the title, body and `data` a firing wrote, `quoted_at` (the price's exchange time), `read_at`;
  - `alert_id SET NULL`: deleting an alert keeps what it said.

**The book (`app/domain/alert_book.py`, pure):**
- Per coin, a lane per axis: `("price", "EUR")`, `("price", "USD")`, `("pct", None)`.
- Per lane, four sorted ladders:
  - `rising` / `falling`: the armed alerts;
  - `rearm_low` / `rearm_high`: fired repeating alerts waiting to move back past the margin.
- A price fires every armed level it passed (`bisect`), and those leave their ladder as PENDING until the database answers.
- Versions only move forward.

**The engine (`app/ingester/alerts.py` + `alert_store.py`), in the leading ingester:**
- **Hook:** `MarketState.on_price` gets every NEW price the market stores, including the held tick of a confirmed jump; never a dropped fat finger.
- **Every 250 ms, `flush()`:**
  - fires: one data-modifying CTE per moment, which updates the alerts `WHERE version = f.version AND status = 'ACTIVE' AND armed` and inserts a notification for each row that matched;
  - re-arms: one UPDATE by id + version.
  - The database's answer updates the book; a refusal makes the book forget that version.
- **Every 1 s, `sync()`:** "what changed in the last 11 s?" (`updated_at`). New or changed alerts are checked at once against the coin's current price, if that price is fresh.
- **Every 60 s:** today's FX rates.
- **Every 10 minutes:** the whole book again, in pages of 5,000 (a backstop for deleted alerts the sync can't see).
- **Never from these prices:** seed prices, prices stale on arrival, loaded prices that are no longer fresh.

**The API:**
- **Service:** `app/services/alert_service.py`.
- **Routes:** `app/api/routes/alerts.py`.
- **Create:** 201, or 200 for a retry. 409 `ALERT_ID_TAKEN`, 422 `ALERTS_FULL` (50 per person, with the user row locked for the count). The currency defaults to your settings.
- **PATCH:**
  - a new target or `ACTIVE` arms the alert again, and a TRIGGERED one becomes ACTIVE;
  - switching repeat off while waiting makes it TRIGGERED;
  - an unchanged PATCH changes nothing.
- **DELETE:** 204 always.
- **Notifications:** keyset pages, `unreadCount`, read one or all.

**Also:**
- `app/domain/alert_messages.py`: "Bitcoin above €65,000" / "BTC is at €65,120.40 (+3.12% in 24 h)." and `data` with the values.
- `app/api/cursors.py`: the cursors, now shared with 6B.
- `sent_fields()`: see finding 1.

## 🔍 Findings

**1. `model_dump()` runs the serializers: PATCH prices arrived as text.**
`body.model_dump(exclude_unset=True)` gave `{"price": "105"}`: the money type's serializer turned the Decimal back into text. `"105" != Decimal("105")` is always true, so every PATCH, even an unchanged one, bumped the version and re-armed the alert. The test caught it at once: `version == 2` after an empty change. Phase 6B's transaction PATCH had the same line. It only worked because asyncpg accepts text for a numeric column. Both now use `sent_fields()`: the fields sent, as Python values.

**2. The backstop reload could have cost the leadership.**
Loading 100,000 alerts in one query held the leader's ONLY connection for 370 ms. The lock check (every second) waits for that connection and gives up after 2 s. So at ~550,000 alerts, the leader would have stepped down at every 10-minute reload, and the standby would have done the same. The load now goes in pages of 5,000: each page takes p50 20 ms, p99 62–70 ms. Between pages the connection serves the other loops, and the event loop serves prices against the old book.

**3. A partial index in the wrong order, hidden by missing statistics.**
The first paged load took 41–65 ms per page. Two causes:
- **The index:** `ix_price_alerts_active` was on `(coin_id) WHERE status = 'ACTIVE'`. For `ORDER BY id LIMIT 5000` PostgreSQL scanned every active alert and top-N sorted them, for each page.
- **The statistics:** the measurement script's `ANALYZE` ran inside a transaction it never committed, so the statistics rolled back. PostgreSQL thought the table was empty; Phase 6B's script has the same line.

The index is now on `(id)`: the pages walk it whatever the statistics say, at 2 ms of PostgreSQL time.

**4. One redundant condition made re-arming 5× slower.**
Re-arming 1,000 alerts took 17 ms, then 178–186 ms once the statistics were real. Those statistics were taken while every alert was armed, so PostgreSQL expected ~0 rows for `NOT a.armed`. It put them on the outside of a nested loop and rescanned the 1,000 ids for each row: 109 ms against 20 ms in a reproduction. A crash changes that distribution in a second, faster than any ANALYZE. The condition was redundant: the version already says the row is unarmed, because every write bumps it. Without it: 26 ms. (The firing statement keeps `status = 'ACTIVE' AND armed`: armed rows are the common case, so the estimate is right, and a test shows that guard working.)

**5. The mutation check: 38 rules broken on purpose, 38 caught**, after three tests were added:
- **"Seed prices never fire" survived:** the test made its alert before the leader started, so the "check new alerts at once" path never ran against the seed's price (which the frozen clock calls fresh). The test now creates the alert after the start.
- **"Fire only if ACTIVE and armed" and "re-arm only at the same version" survived:** the version check alone refused everything the tests tried. A new test changes rows WITHOUT bumping the version (a future writer's mistake) and shows the second guard working.

**6. The numbers.**

Measured with `scripts/measure_alerts.py` (100,000 alerts, 32 coins, 4 currencies, 2,000 people):

| | Result |
| --- | --- |
| one price checked against the book | p50 3.5 µs, p99 15 µs: ~250,000 prices / s on one core |
| the same price by looping over the coin's 3,125 alerts | 150 µs (43× slower, and it grows with the alerts) |
| a crash (one coin −25 % in one price) | 793 alerts found in 0.8 ms |
| the book in memory | 24.8 MB, built in ~350 ms |
| the every-second sync, nothing changed / 20 changed | p50 0.2 ms / 0.2 ms |
| the full load, pages of 5,000 | each p50 20 ms; 100,000 in ~500 ms |
| fire 1 / 100 / 2,000 alerts + notifications, one statement | p50 0.3–1 / 4–5 / 47 ms |
| the same 2,000 fired again (stale copies) | 0 fired, 14 ms |
| re-arm 1,000 | 26 ms |
| a running leader: price arrives → notification committed | p50 177–186 ms, p99 246–255 ms (the flush runs every 250 ms) |
| on disk, 100,000 alerts | 14 MB + 10 MB of indexes |

Live, with `scripts/live_alerts.py` (the real ingester on Coinbase, the API, the demo account):

| | Result |
| --- | --- |
| alerts already met when made (USD, EUR, a 24 h change) | notification after 644 / 968 / 1006 ms (the sync + the flush) |
| repeating alerts 0.005 % either side of 5 coins' prices, 90 s | 9 real crossings; the exchange's time → committed p50 293 ms, max 416 ms |
| re-fired inside the margin | none (each repeating alert fired once in 90 s) |
| one-time alerts fired exactly once / far-away alerts untouched | yes / yes |
| `GET /me/alerts` (15) / `GET /me/notifications` (12) | p50 2 / 2 ms |
| the leader's own count | 2,607 prices checked in 2 minutes, 0 refused by the database |

## 🧠 Backend Concepts Demonstrated

- **An in-memory index for a hot path:** sorted levels and binary search instead of a scan.
- **Level-triggered with removal:** "every armed target already passed" catches any jump without keeping the previous price.
- **Decide fast, commit carefully:** in memory on the price path, batched writes off it.
- **Exactly once by a conditional write:** compare-and-set on a version, plus a guard on the state, in a data-modifying CTE (two tables, one atomic statement on an autocommit connection).
- **Monotonic versions** make concurrent updates order-independent.
- **Polling the source of truth with an overlap** instead of a lossy message bus.
- **Hysteresis** against flapping.
- **Freshness gates:** no action from stale data after an outage.
- **Holding a shared resource briefly:** paging, yielding to the event loop.
- **Reading plans:** partial index order, missing statistics, a stale estimate of a skewed column.

## 🔄 Data Flow

```
Phone ─ POST /me/alerts {id, coinId, kind, price, currency, repeat}
        └► price_alerts (ACTIVE, armed, version 1, updated_at)

Ingester (leader), every 1 s ─ SELECT ... WHERE updated_at > last look − 10 s
        └► AlertBook.put() (versions only move forward)
           └► checked at once against the coin's current price, if fresh

Coinbase trade ─► MarketState.apply() ─► new price stored ─► on_price()
        └► AlertBook.check(): price × rate per currency lane → bisect → fired / re-armed (PENDING)

Every 250 ms ─ flush()
        └► WITH f AS (unnest ...),
                fired AS (UPDATE price_alerts ... WHERE version = f.version AND status = 'ACTIVE' AND armed RETURNING ...),
                notified AS (INSERT INTO notifications ... FROM fired JOIN f)
           SELECT ... FROM fired
           → the book: fired (TRIGGERED, or waiting to re-arm) · refused (forgotten)

Phone ─ GET /me/notifications ─► "Bitcoin above €65,000"          (7B: FCM push + stream `alert`)
```

## 📁 Important Files

| File | Why it matters |
| --- | --- |
| `app/models/alert.py` | kinds, status vs armed, why every change bumps the version |
| `app/domain/alert_book.py` | the sorted ladders, lanes per currency, hysteresis, versions (pure) |
| `app/ingester/alerts.py` | the engine: on every price, flush, sync, reload in pages, freshness |
| `app/ingester/alert_store.py` | the exactly-once statement, the paged load, re-arming (and why without `NOT armed`) |
| `app/market/state.py` | `on_price`: every new price, the held tick of a confirmed jump included |
| `app/domain/alert_messages.py` | what a notification says, and its `data` |
| `app/services/alert_service.py`, `app/api/routes/alerts.py` | the API: create, edit rules, delete, notifications |
| `scripts/measure_alerts.py`, `scripts/live_alerts.py` | the numbers above |
| `tests/test_alert_book.py`, `tests/test_alerts.py` | 44 tests (11 pure incl. Hypothesis against brute force, 33 with PostgreSQL) |
| `tests/fixtures/contract/alerts_v1.json`, `notifications_v1.json` | what the apps decode in their 7B |

## 🧩 Important Classes

- **`PriceAlert`**, **`Notification`**: the tables.
- **`WatchedAlert`**: an alert as the engine sees it, with `fire_level()` and `rearm_level()`.
- **`Ladder`**, **`Lane`**, **`AlertBook`**: the index. `check()` returns **`Crossings`** (fired **`Firing`**s, re-armed alerts).
- **`AlertWatcher`**: the engine's loop work: `on_quote`, `flush`, `sync`, `reload`.
- **`FireRequest`**: one firing, ready for the statement.
- **`AlertService`**, **`NotificationService`**, **`AlertData`**: the API side.

## 🎤 Interview Notes

- **"How would you check 100,000 price alerts on every tick?"** Per instrument, keep the thresholds sorted: one binary search finds every threshold the price passed, O(log n + k). Group by currency so the conversion happens once per lane.
- **"What if the price jumps over a threshold between ticks?"** Make the check level-triggered with removal: every armed threshold now passed was crossed. Fired ones leave the index, so there's no repeat and no previous price to track.
- **"How do you guarantee an alert fires exactly once?"** The in-memory decision is only a proposal. The database applies it with a compare-and-set (`WHERE version = seen AND armed`), and the notification is written in the same atomic statement. Duplicates from retries, stale copies or a second leader match nothing.
- **"How does the engine learn about new alerts?"** Poll the source of truth with an overlap window; versions make re-reads idempotent. Pub/sub is faster but can lose messages; if you use it, use it as a wake-up hint next to the poll.
- **"How do you avoid alert spam?"** Hysteresis for repeating alerts (re-arm past a margin). Freshness gates, so an outage doesn't fire a storm from stale data. Never fire on unconfirmed outliers (the bad-tick filter upstream).
- **"Why did a redundant WHERE condition make a query 5× slower?"** The planner estimated it from statistics taken before the distribution changed and chose a nested loop on the wrong side. If a condition adds no correctness, it can still cost you a plan.

## ✅ Learning Checklist

- [ ] I can explain why "every armed target at or below the price" catches a jump, and why fired alerts must leave the list.
- [ ] I can write the firing CTE from memory and say what each WHERE condition protects against.
- [ ] I can explain status vs armed, and walk a repeating alert through fire → wait → re-arm → fire.
- [ ] I can say which prices are never checked and why.
- [ ] I can explain why the sync re-reads 10 s, and why that's harmless.
- [ ] I can explain why a deleted alert lingers in memory, and the two ways it's let go.
- [ ] I can explain why the full load is paged, with the 2 s number.
- [ ] I can read the two plans of finding 4 and say what the planner believed.

## 🔮 Future Improvements

- **7B (next):** devices, an outbox row in the firing statement, FCM push from the worker, the stream's `auth` + `alert` messages, trigger → push measured.
- **A cooldown for repeating alerts** (at most one per N minutes) on top of the margin, for very volatile coins.
- **Per-alert expiry** ("only today") and **quiet hours** per person.
- **Alerts on a coin's own volume or on portfolio value** (the book's lanes generalize to any number).
- **A Redis wake-up hint** next to the poll, if one second of sync delay ever matters.
- **Phase 6B's measurement script** has the same uncommitted `ANALYZE`; its numbers were taken without statistics and should be re-measured.
