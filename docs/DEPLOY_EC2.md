# ☁️ Deployment: CryptoTracker API on AWS EC2 (next to the other APIs)

> **Goal:** run this API, its ingester and its worker on the same EC2 instance as SpendWise and the other APIs, at its own path:
> **`https://<domain>/cryptotracker/`** (SpendWise: `/spendwise/`, Movie Explorer: `/movieexplorer/`, Evently: `/evently/`, Momentum: `/momentum/`, ConnectHub: `/connecthub/`, DevJourney: `/devjourney/`, RoamReady: `/roamready/`, TrackLite: `/tracklite/`, FlagKit: `/flagkit/`).
>
> **Stack:** git pull + Python venv + systemd + Nginx + HTTPS, the same scripts-over-SSH setup as the other APIs, plus Redis on the server. The instance itself and every concept are explained in SpendWise-APi's [docs/DEPLOY_EC2.md](https://github.com/MuhammadFaheemAkram/SpendWise-APi/blob/main/docs/DEPLOY_EC2.md). This page covers what's different for CryptoTracker.

---

## 🔑 What it needs from outside (keys and services)

| What | Needed? | What it's for | What to do |
|---|---|---|---|
| A **Neon** database (its own) | **Yes** | Everything stored | Create it, copy the **direct** URL (not `-pooler`: the ingester's leader lock is a session-level advisory lock, which a pooler breaks). The ingester keeps a connection open and saves prices every 5 s, so this database **never sleeps**: check that your Neon plan's compute hours cover an always-on database |
| `JWT_SECRET_KEY` | **Yes** | Signs logins | Generate on the server (command in the env file) |
| **Coinbase** (public WebSocket + REST) | Used, **no key** | Live trades for the 27 coins it lists, minute candles, history | Nothing. The server only needs outbound HTTPS (EC2 allows it by default) |
| **CoinGecko** | Used; **key optional but recommended** | The coin catalogue (every 5 min), prices for the coins Coinbase doesn't list (every 60 s), a year of history | Create the free **Demo** key at coingecko.com/en/developers/dashboard and set `COINGECKO_API_KEY`. Without it CoinGecko limits by IP address, and a cloud server's IP is often shared, so calls can be refused (429). It's a Demo key (`x-cg-demo-api-key`), not a Pro key |
| **Frankfurter** (the ECB's exchange rates) | Used, **no key** | `GET /v1/fx`, portfolio values in other currencies | Nothing |
| **Firebase Cloud Messaging** | **Optional** | Price-alert pushes when the app is closed (Android; the iOS app registers without a push token) | Until then `PUSH_PROVIDER=log`: alerts still fire, show on the live stream and in `/v1/me/notifications`, and each push is written to the worker's log. For real pushes, see "Push notifications (FCM)" below |
| `MARKET_FEED=live` | Set in the env file | Real prices | Already `live` in the template. `simulated` is the apps' random walk (no internet needed) |

So **no key is required to get live prices**. The CoinGecko Demo key is the one I'd add from day one; the Firebase key only when you want pushes.

---

## 🏗 The picture

```
 phone ──HTTPS / WSS──► Nginx :443  (one site, one certificate: /etc/nginx/sites-available/apis)
                          ├─ /spendwise/...        ──► spendwise-api.service    127.0.0.1:8000
                          ├─ ...
                          └─ /cryptotracker/...    ──► cryptotracker-api.service 127.0.0.1:8016 ──┬─► Neon
                             /cryptotracker/v1/ws  ──► (the same process: the live stream)         │
                                                       cryptotracker-ingester.service ─────────────┤─► Redis 127.0.0.1:6379, db 12
                                                       cryptotracker-worker.service ───────────────┘
                          Coinbase, CoinGecko, Frankfurter, FCM ◄── the ingester and the worker (outbound HTTPS)
```

| File | Role |
|---|---|
| `deploy/ec2/setup_server.sh` | **Once per server:** packages (with **Redis**, localhost only), swap and uv (skipped if another API already did them), the `cryptotracker` user, clone + venv in `/opt/cryptotracker/cryptotracker-api`, secrets file, the three systemd units, this API's Nginx paths, first deploy. Safe to run again |
| `deploy/ec2/deploy.sh` | **Every deploy:** `git pull --ff-only` → `uv pip install -r requirements.txt` → `alembic upgrade head` → **load the starting market** (`scripts.seed_demo_data`: the apps' 32 coins if the database has none, a no-op after) → restart the API, the ingester **and** the worker → wait for `/health` |
| `deploy/ec2/run.sh` | **One-off commands** with the server's settings, as the `cryptotracker` user: check the Firebase key, seed demo data, `alembic current` |
| `deploy/ec2/cryptotracker-api.service` | systemd unit: `uvicorn app.main:app` on `127.0.0.1:8016 --root-path /cryptotracker`, one process, restart on crash, sandboxed, room for many open sockets (`LimitNOFILE=65536`) |
| `deploy/ec2/cryptotracker-ingester.service` | systemd unit: `python -m app.ingester`, the one process that moves the market and fires alerts |
| `deploy/ec2/cryptotracker-worker.service` | systemd unit: `python -m app.worker` (catalogue, candles, exchange rates, pushes) |
| `deploy/ec2/nginx-apis.conf` | The shared Nginx site (same file as in the other repos; whichever API is set up first creates it) |
| `deploy/ec2/nginx-location-cryptotracker.conf` | This API's paths: `/cryptotracker/` → `127.0.0.1:8016`, the WebSocket at `/cryptotracker/v1/ws`, and `/cryptotracker/metrics` closed (`/etc/nginx/apis.d/cryptotracker.conf`) |
| `deploy/ec2/cryptotracker.env.example` | Template for `/etc/cryptotracker/cryptotracker.env` |

**How the path works:** Nginx strips `/cryptotracker` before passing the request on, so the API's routes don't change (`/cryptotracker/v1/market/coins` reaches the app as `/v1/market/coins`). `--root-path /cryptotracker` makes Swagger at `/cryptotracker/docs` load `/cryptotracker/openapi.json`.

**The live stream.** `wss://<domain>/cryptotracker/v1/ws` is a WebSocket. Its own Nginx location passes the upgrade on and copies bytes both ways with no buffering; the API pings every 20 s and sends a heartbeat after 15 s of quiet, so Nginx's 60 s timeout only closes connections that are really gone. On a deploy the API tells every phone `closing` (`server_restart`, with a `retryMs` spread over a few seconds) and the apps reconnect.

**What runs, compared with docker-compose.yml:** the API (one process instead of two replicas, for memory), **one** ingester instead of a leader plus a hot standby (if it crashes, systemd starts it again within seconds and it takes the market over from the last prices; meanwhile the API serves the last prices, marked stale after a minute), and the worker. Neon replaces `db`, the server's Redis replaces `redis`, `migrate` is a step of `deploy.sh`. Not on the server: the `proxy` container (the shared Nginx site does its job), Jaeger (`OTEL_ENABLED=false`) and Prometheus (each process still has its counters; the API's are at `http://127.0.0.1:8016/metrics` on the server only).

**One Redis, one CryptoTracker.** The market is announced on Redis channels (`ct:market:batches`, `ct:alerts:fired`), and Redis channels are shared by all its databases. Don't run a second CryptoTracker (a staging copy, the tests) against the server's Redis, or the two would hear each other's prices.

---

## 🛠 Deploy it (once)

**0. Order matters on the existing server.** SpendWise must be on the shared site first (its `setup_server.sh` moves it from `/` to `/spendwise/`). This script checks and stops with that instruction if SpendWise still has its old site. On a fresh server it doesn't matter.

**1. A Neon database for CryptoTracker** (its own project or database, not another API's). Copy its **direct** connection string (the host without `-pooler`).

**2. Log in and run the setup:**

```bash
ssh spendwise-ec2
curl -fsSLo setup_cryptotracker.sh https://raw.githubusercontent.com/MuhammadFaheemAkram/CryptoTracker-APi/main/deploy/ec2/setup_server.sh
sudo bash setup_cryptotracker.sh
```

It installs Redis if it isn't there yet (`redis-cli ping` → `PONG`), and reuses the shared site's domain and HTTPS certificate.

**3. Fill in the secrets:**

```bash
sudo nano /etc/cryptotracker/cryptotracker.env
```

- `DATABASE_URL`: Neon's URL **changed in two places**, because CryptoTracker's async driver (asyncpg) refuses Neon's `?sslmode=require&channel_binding=require`:

  ```
  Neon gives:  postgresql://USER:PASSWORD@ep-xxxx.eu-central-1.aws.neon.tech/neondb?sslmode=require&channel_binding=require
  Use:         postgresql+asyncpg://USER:PASSWORD@ep-xxxx.eu-central-1.aws.neon.tech/neondb
  ```

  Keep `PGSSLMODE=require` (already in the file): asyncpg reads it, so every connection still uses TLS.
- `JWT_SECRET_KEY`: generate it with the command in the file.
- `COINGECKO_API_KEY`: remove the `#` and paste your Demo key (recommended, see the table above).
- `MARKET_FEED=live`, `REDIS_URL`, the pool sizes and the GC settings are already right for this server.

**4. First deploy:**

```bash
sudo bash /opt/cryptotracker/cryptotracker-api/deploy/ec2/deploy.sh
```

Step 3 runs the migrations and loads the 32 starting coins (`Market: 32 new coins`). Then → `Healthy: {"status":"ok","database":"ok","redis":"ok"}` and the public URL. In the first minutes the worker replaces the catalogue with CoinGecko's, learns which coins Coinbase trades, and loads the history for the charts (a few minutes of calls; the charts fill in as it goes). Check from your Mac:

```bash
curl -s https://<domain>/cryptotracker/ready
```

`"market": "live"` means the ingester is leading. Then `https://<domain>/cryptotracker/docs` and `https://<domain>/cryptotracker/v1/market/quotes`: the quotes' `source` should be `coinbase` or `coingecko`, not `simulated`.

Optional, demo data: add `DEMO_USER_PASSWORD=...` to the env file, then `sudo bash /opt/cryptotracker/cryptotracker-api/deploy/ec2/run.sh scripts.seed_demo_data` (creates `demo@cryptotracker.app` with a sample watchlist and portfolio; for a test server, not a real one).

**5. Point the apps at it.** The base URL is **`https://<domain>/cryptotracker/`** and the stream is **`wss://<domain>/cryptotracker/v1/ws`**.

---

## 🔁 Every deploy after that

Push to GitHub, then:

```bash
ssh spendwise-ec2 'sudo bash /opt/cryptotracker/cryptotracker-api/deploy/ec2/deploy.sh'
```

It only restarts `cryptotracker-api`, `cryptotracker-ingester` and `cryptotracker-worker`; the other APIs keep running. The ingester hands the market over cleanly (the new one continues from the exact last prices), and the phones on the stream reconnect by themselves.

| Task | Command |
|---|---|
| Status | `sudo systemctl status cryptotracker-api cryptotracker-ingester cryptotracker-worker` |
| Live logs (API / ingester / worker) | `sudo journalctl -u cryptotracker-api -f` / `-u cryptotracker-ingester -f` / `-u cryptotracker-worker -f` |
| Restart without deploying | `sudo systemctl restart cryptotracker-api cryptotracker-ingester cryptotracker-worker` |
| Is the market moving? | `curl -s http://127.0.0.1:8016/ready` (`"market": "live"`) |
| Watch the prices arrive | `redis-cli -n 12 subscribe ct:market:batches` |
| Is CoinGecko refusing us? | `sudo journalctl -u cryptotracker-worker --since "1 hour ago" \| grep -i coingecko` |
| Jobs waiting in the queue | `redis-cli -n 12 zcard arq:queue` |
| Which migration the database is on | `sudo bash /opt/cryptotracker/cryptotracker-api/deploy/ec2/run.sh alembic current` |
| All APIs' paths | `ls /etc/nginx/apis.d/` |
| Memory with all APIs | `free -h` |

**Many phones at once.** Each open stream holds one connection in the API and two in Nginx. The API's unit allows 65,536 open files. Ubuntu's Nginx allows 768 connections per worker process (`worker_connections` in `/etc/nginx/nginx.conf`, shared by every API on the server), so about 750 open apps on a 2-CPU instance. Raise it there when you get close (for example to 4096, then `sudo nginx -t && sudo systemctl reload nginx`).

---

## 🔔 Push notifications (FCM), when you want real ones

Until then `PUSH_PROVIDER=log`: alerts still fire on time, reach an open app over the stream, and each push is written to the worker's log.

1. In the Firebase console (the app's project): Project settings → Service accounts → **Generate new private key** (a JSON file; a secret).
2. Copy it to the server and put it where the services can read it but not change it:

   ```bash
   scp firebase-service-account.json spendwise-ec2:/tmp/
   ssh spendwise-ec2
   sudo install -d -o root -g cryptotracker -m 750 /opt/cryptotracker/cryptotracker-api/secrets
   sudo install -o root -g cryptotracker -m 640 /tmp/firebase-service-account.json /opt/cryptotracker/cryptotracker-api/secrets/
   rm /tmp/firebase-service-account.json
   ```

   (`secrets/` is in `.gitignore`, so `git pull` never touches it.)
3. In `/etc/cryptotracker/cryptotracker.env`: `PUSH_PROVIDER=fcm` and `FIREBASE_CREDENTIALS_FILE=secrets/firebase-service-account.json`, then `sudo systemctl restart cryptotracker-worker`.
4. Check it: `sudo bash /opt/cryptotracker/cryptotracker-api/deploy/ec2/run.sh scripts.check_fcm` (a dry run: FCM checks the key and sends nothing). Add `--token <fcm-token>` (from the app's debug log) for a real push to one phone.

---

**The apps:** the base URL for the EC2 server is `https://<domain>/cryptotracker/`, the stream `wss://<domain>/cryptotracker/v1/ws`.
