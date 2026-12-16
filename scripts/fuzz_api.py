"""
FUZZ EVERY REST ENDPOINT FROM THE OPENAPI SCHEMA, WITH SCHEMATHESIS (Phase 8B,
from FlagKit's).

    .venv/bin/python -m scripts.fuzz_api                  # every operation, 50 examples each
    .venv/bin/python -m scripts.fuzz_api --examples 300   # longer
    .venv/bin/python -m scripts.fuzz_api --seed 8016      # repeat a run exactly
    .venv/bin/python -m scripts.fuzz_api --with-nul       # NUL characters everywhere: never a 500

WHAT FUZZING ADDS TO THE TESTS
The tests check what we THOUGHT of. Schemathesis reads /openapi.json (the
schema FastAPI writes from our code) and generates hundreds of requests per
endpoint: valid ones, edge cases (empty strings, huge numbers, odd Unicode,
wrong types, missing fields), then checks every answer:

    not_a_server_error            never a 500
    status_code_conformance       only status codes the schema lists
    response_schema_conformance   the body matches the documented model
    content_type_conformance      the documented Content-Type
    negative_data_rejection       invalid input -> 4xx, never 2xx
    positive_data_acceptance      valid input is not rejected as malformed
    ignored_auth                  an endpoint that needs a token refuses requests without one
    ... (`st run --help` lists them all)

For CryptoTracker the valuable targets are the money fields (a price or an
amount is TEXT with up to 18 decimals: "1e400", "-0", "١٢٣" in Arabic digits,
"Infinity"), the moments (executedAt), the cursors (opaque text we decode),
and the currencies and ranges (closed lists). A 500 there is a crash on a
real phone's input.

Android analogy: a monkey test (adb shell monkey), but aimed: it knows the
shape of every request from the schema.

ONE CREDENTIAL, ONE PASS
The market is public (the token is ignored there), /v1/me... needs a signed-in
person. One pass with that person's access token covers both; `ignored_auth`
also sends each private request WITHOUT it and expects a 401.

Every path parameter is one that EXISTS (a `schemathesis.toml` written for the
run): {coin_id} bitcoin, {transaction_id} a real BUY, {alert_id} a real alert,
{notification_id} a real notification, {installation_id} a registered device.
Random ids only ever reach the 404; the interesting code is behind it.

HOW IT RUNS (nothing touches your dev data)
  1. fresh tables in the TEST database, the 32 coins, today's candle
     partitions, a week of exchange rates (so ?currency=EUR has a rate)
  2. the API on 127.0.0.1:8017 against them (uvicorn, a subprocess), with
     rate limits OFF (thousands of requests a minute: a 429 isn't what we're
     looking for) and Redis db 5 (no ingester: the market is the seed prices)
  3. a person, a purchase, an alert, a device (through the API) and a
     notification (written directly: only the ingester fires alerts)
  4. two `st run` passes (the reports land in var/fuzz/):
       single     examples, coverage, fuzzing: one request at a time, ids pinned
       stateful   sequences that follow the schema's links (create, then read,
                  change, delete what was created), nothing pinned
  5. the API is stopped; the exit code is 0 only if nothing new was found

THE BASELINE (scripts/fuzz_baseline.json): failures we READ and accepted.
Schemathesis only knows the schema, not the business rules, so some
"schema-valid request rejected" findings are the API being right (a sale
larger than what you hold is valid JSON and still a 409). PHASE_8B_SUMMARY.md
lists each one and why. Listed there, they don't fail the run; ANYTHING new
still does. Add to it with --update-baseline, only after reading every new
failure.

Not fuzzed here: GET /v1/ws (a WebSocket; tests/test_stream_fuzz.py fuzzes
its protocol) and /metrics (not in the schema).
"""

import argparse
import asyncio
import os
import secrets
import subprocess
import sys
import time
import urllib.request
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import httpx

from app.core.config import PROJECT_ROOT, settings

PORT = 8017  # the dev API is 8016
BASE = f"http://127.0.0.1:{PORT}"
REDIS_URL = "redis://localhost:6379/5"
EMAIL = "fuzz-person@example.com"
BASELINE = PROJECT_ROOT / "scripts" / "fuzz_baseline.json"
REPORT_DIR = PROJECT_ROOT / "var" / "fuzz"


async def prepare_database() -> None:
    """Fresh tables like the test suite, plus what the endpoints read: coins, partitions, rates."""
    from app.core.database import create_db_engine
    from app.models import Base
    from app.models.account_data import QUOTE_CURRENCIES, FxRate
    from app.services.candle_partitions import create_missing_partitions
    from app.services.market_seed import seed_market
    from sqlalchemy.ext.asyncio import async_sessionmaker

    engine = create_db_engine(settings.test_database_url)
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.drop_all)
        await connection.run_sync(Base.metadata.create_all)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    today = datetime.now(UTC).date()
    async with sessions() as session:
        await seed_market(session)
        await create_missing_partitions(session, [today + timedelta(days=offset) for offset in range(-2, 3)])
        # A week of made-up but plausible rates: the fuzzer needs A rate, not the ECB's.
        made_up = {"EUR": Decimal("0.92"), "GBP": Decimal("0.79"), "JPY": Decimal("151.3")}
        for days_ago in range(8):
            for quote in QUOTE_CURRENCIES:
                session.add(FxRate(quote=quote, day=today - timedelta(days=days_ago), rate=made_up[quote]))
        await session.commit()
    await engine.dispose()


async def add_notification(user_id: str, alert_id: str) -> str:
    """One notification, as the ingester's firing statement would write it (already pushed)."""
    from app.core.database import create_db_engine
    from app.models.alert import Notification
    from sqlalchemy.ext.asyncio import async_sessionmaker

    engine = create_db_engine(settings.test_database_url)
    now = datetime.now(UTC)
    notification_id = uuid.uuid4()
    async with async_sessionmaker(engine)() as session:
        session.add(
            Notification(
                id=notification_id,
                user_id=uuid.UUID(user_id),
                alert_id=uuid.UUID(alert_id),
                coin_id="bitcoin",
                kind="PRICE_ALERT",
                title="Bitcoin above $1",
                body="BTC is at $90,000.",
                data={"alertKind": "PRICE_ABOVE", "coinId": "bitcoin", "value": "90000", "target": "1",
                      "currency": "USD", "priceUsd": "90000", "targetPct": None, "change24hPct": 1.5,
                      "alertId": alert_id},
                quoted_at=now,
                created_at=now,
                push_state="SENT",
                pushed_at=now,
            )
        )
        await session.commit()
    await engine.dispose()
    return str(notification_id)


def make_person() -> dict:
    """The person's access token and the ids the fuzzer works on, all made through the API."""
    # A throwaway account in the TEST database only, with a password made for this run.
    password = secrets.token_urlsafe(18)
    installation = str(uuid.uuid4())
    with httpx.Client(base_url=BASE, trust_env=False) as client:
        client.post("/v1/auth/register", json={"email": EMAIL, "name": "Fuzz Person", "password": password}).raise_for_status()
        response = client.post(
            "/v1/auth/login", data={"username": EMAIL, "password": password}, headers={"X-Installation-ID": installation}
        )
        response.raise_for_status()
        token = response.json()["access_token"]
        auth = {"Authorization": f"Bearer {token}"}
        me = client.get("/v1/me", headers=auth).json()
        client.put(f"/v1/me/devices/{installation}", json={"platform": "ANDROID", "pushToken": "fuzz-" + "x" * 150}, headers=auth).raise_for_status()
        client.put("/v1/me/watchlist/bitcoin", headers=auth).raise_for_status()
        # A purchase big enough that most generated sales still fit in it.
        transaction_id = str(uuid.uuid4())
        client.post(
            "/v1/me/portfolio/transactions",
            json={"id": transaction_id, "coinId": "bitcoin", "type": "BUY", "amount": "1000", "price": "40000",
                  "currency": "USD", "executedAt": (datetime.now(UTC) - timedelta(days=3)).isoformat()},
            headers=auth,
        ).raise_for_status()
        alert_id = str(uuid.uuid4())
        client.post(
            "/v1/me/alerts",
            json={"id": alert_id, "coinId": "bitcoin", "kind": "PRICE_ABOVE", "price": "1000000", "currency": "USD"},
            headers=auth,
        ).raise_for_status()
    notification_id = asyncio.run(add_notification(me["id"], alert_id))
    return {
        "token": token,
        "parameters": {
            "path.coin_id": "bitcoin",
            "path.transaction_id": transaction_id,
            "path.alert_id": alert_id,
            "path.notification_id": notification_id,
            "path.installation_id": installation,
        },
    }


def wait_until_ready(server: subprocess.Popen) -> None:
    for _ in range(100):
        if server.poll() is not None:
            raise SystemExit("The API didn't start; see its output above.")
        try:
            urllib.request.urlopen(f"{BASE}/health", timeout=1)
            return
        except OSError:
            time.sleep(0.2)
    raise SystemExit("The API didn't become ready in 20 s.")


def run_fuzzer(name: str, phases: str, token: str, args, config_file) -> int:
    print(f"\n=== {name}: {phases} ===", flush=True)
    command = [
        str(PROJECT_ROOT / ".venv" / "bin" / "st"), "--config-file", str(config_file), "run", f"{BASE}/openapi.json",
        "--header", f"Authorization: Bearer {token}",
        "--phases", phases,
        # NUL (\u0000) in text: PostgreSQL can't store it, so every text field
        # answers 422 (one handler, app/core/exceptions.py). Schemathesis can't
        # know that rule and would call each such 422 "valid data rejected". So
        # the normal pass doesn't generate NUL, and `--with-nul` runs again WITH
        # it, checking only what matters there: never a 500.
        "--checks", "not_a_server_error" if args.with_nul else "all",
        "--generation-allow-x00", "true" if args.with_nul else "false",
        "--max-examples", str(args.examples),
        "--workers", str(args.workers),
        "--report", "junit,har",
        "--report-dir", str(REPORT_DIR / name),
        "--output-truncate", "true",
        "--no-color",
    ]
    if args.seed is not None:
        command.extend(["--seed", str(args.seed)])
    if (BASELINE.exists() or args.update_baseline) and not args.with_nul:
        command.extend(["--baseline", str(BASELINE)])
    if args.update_baseline:
        command.append("--baseline-update")
    # The token is printed nowhere: Schemathesis masks Authorization by default
    # (in the HAR report too).
    return subprocess.call(command, cwd=PROJECT_ROOT)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--examples", type=int, default=50, help="examples per operation (fuzzing phase)")
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--with-nul", action="store_true", help="generate NUL characters too, and check only for 500s")
    parser.add_argument(
        "--update-baseline",
        action="store_true",
        help=f"add this run's failures to {BASELINE.name} (only after reading each one: see the docstring)",
    )
    args = parser.parse_args()

    if settings.test_database_url is None or settings.test_database_url == settings.database_url:
        raise SystemExit("Set TEST_DATABASE_URL (a separate database): this script empties it.")
    asyncio.run(prepare_database())
    REPORT_DIR.mkdir(parents=True, exist_ok=True)

    environment = dict(os.environ)
    environment.update(
        {
            "DATABASE_URL": settings.test_database_url,
            "REDIS_URL": REDIS_URL,
            "RATE_LIMIT_ENABLED": "false",
            "OTEL_ENABLED": "false",
            "PUSH_PROVIDER": "log",
            "LOG_LEVEL": "WARNING",  # only problems (and every 500's traceback); Schemathesis prints the rest
        }
    )
    server = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app", "--host", "127.0.0.1", "--port", str(PORT)],
        cwd=PROJECT_ROOT,
        env=environment,
    )
    try:
        wait_until_ready(server)
        made = make_person()
        # Ids, not secrets: the token goes on the command line's header only.
        pinned = REPORT_DIR / "pinned.toml"
        lines = ["[parameters]"] + [f'"{name}" = "{value}"' for name, value in made["parameters"].items()]
        pinned.write_text("\n".join(lines) + "\n")
        # The stateful phase follows LINKS: it creates a transaction, then
        # PATCHes the id the API returned. A pinned {transaction_id} would
        # override that id (Schemathesis then reported "created resource not
        # found" for our fixture, which the fuzzing phase had deleted), so it
        # runs as its own pass, with nothing pinned.
        unpinned = REPORT_DIR / "unpinned.toml"
        unpinned.write_text("# nothing pinned: ids come from the API's own responses\n")
        single = run_fuzzer("single", "examples,coverage,fuzzing", made["token"], args, pinned)
        stateful = 0 if args.with_nul else run_fuzzer("stateful", "stateful", made["token"], args, unpinned)
        print(f"\nSingle requests: exit {single}; stateful sequences: exit {stateful}")
        return single or stateful
    finally:
        server.terminate()
        server.wait(timeout=15)


if __name__ == "__main__":
    sys.exit(main())
