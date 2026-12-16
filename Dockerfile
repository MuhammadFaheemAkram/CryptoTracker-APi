# ---------------------------------------------------------------------------
# CryptoTracker API image (Phase 8). ONE image, run by docker-compose.yml as
# every process of the system:
#
#     api        uvicorn app.main:app           (the default command, x2)
#     ingester   python -m app.ingester         (x2: one leads, one waits)
#     worker     python -m app.worker           (arq)
#     migrate    alembic upgrade head           (once, then exits)
#     seed       python -m scripts.seed_demo_data   (by hand)
#
# Built from FlagKit's. One image for all of them: they share the models and
# the money rules, so they must never run different versions of them.
# ---------------------------------------------------------------------------
FROM python:3.15-slim

# No .pyc files; logs go straight to `docker logs` (no buffering).
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# Dependencies FIRST, in their own layer: a code change doesn't reinstall them.
# (No system packages: asyncpg, argon2, grpc-free OTLP and the others ship wheels.)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Never run as root inside the container.
RUN useradd --create-home --uid 1000 cryptotracker

COPY app ./app
COPY alembic ./alembic
COPY alembic.ini .
COPY scripts ./scripts

USER cryptotracker
# 8016: the API. 9101: the ingester's and the worker's /metrics (Phase 8),
# reached only inside the Compose network (Prometheus scrapes it).
EXPOSE 8016 9101

# The default command is the API: ONE Uvicorn process per container. Compose
# runs two containers behind nginx instead of `--workers 2` in one, so a
# deploy can restart them one at a time while the other keeps the sockets.
#
#   exec                          Uvicorn becomes PID 1 and gets Docker's SIGTERM
#                                 (our drain runs first: app/main.py,
#                                 drain_streams_on_exit, Phase 4)
#   --proxy-headers               the phone's IP from nginx's X-Forwarded-For (the
#                                 per-IP stream and login limits need it)
#   --forwarded-allow-ips '*'     ...trusted from any address: ONLY safe because the
#                                 API has no published port (nginx is the only way
#                                 in) AND nginx OVERWRITES X-Forwarded-For with the
#                                 address it saw (deploy/nginx/nginx.conf)
#   --timeout-graceful-shutdown   requests in flight get 15 s after SIGTERM; the
#                                 sockets are told to come back in 1-10 s at once
#   --timeout-keep-alive 75       longer than nginx's keepalive_timeout (60 s): the
#                                 proxy closes idle connections first
#   (--ws-max-size is NOT lowered: the session checks the 4 KB limit itself, so
#   the phone gets the protocol's `closing message_too_big` first, Phase 4)
CMD ["sh", "-c", "exec uvicorn app.main:app --host 0.0.0.0 --port 8016 --proxy-headers --forwarded-allow-ips '*' --timeout-graceful-shutdown 15 --timeout-keep-alive 75"]
