#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# DEPLOY the latest code from GitHub to this EC2 server.
#
# On the server:        sudo bash /opt/cryptotracker/cryptotracker-api/deploy/ec2/deploy.sh
# From your Mac:        ssh <your-ec2-host> 'sudo bash /opt/cryptotracker/cryptotracker-api/deploy/ec2/deploy.sh'
#
#   1. pull the new code         (git, fast-forward only)
#   2. install new packages      (uv pip install -r requirements.txt)
#   3. migrate the database      (alembic upgrade head, ONCE, before the restart)
#                                   + load the starting market (the apps' 32 coins) if the
#                                  database has none (scripts.seed_demo_data; a no-op after)
#   4. restart cryptotracker-api, cryptotracker-ingester, cryptotracker-worker
#   5. check it's healthy        (GET /health, else show the logs and fail)
#
# Same steps as the other APIs' deploy.sh on this server; only CryptoTracker's
# services restart (a few seconds of downtime), the other APIs keep running.
# ---------------------------------------------------------------------------

set -euo pipefail

APP_USER="cryptotracker"
APP_DIR="/opt/cryptotracker/cryptotracker-api"
ENV_FILE="/etc/cryptotracker/cryptotracker.env"
APP_PATH="cryptotracker"
BRANCH="${BRANCH:-main}"
UNITS=("cryptotracker-api" "cryptotracker-ingester" "cryptotracker-worker")
AFTER_MIGRATE=("/opt/cryptotracker/cryptotracker-api/.venv/bin/python -m scripts.seed_demo_data")
AFTER_MIGRATE_LABEL="starting market"
HEALTH_URL="http://127.0.0.1:8016/health"
HEALTH_OK='"database":"ok"'

step() { echo; echo "==> $*"; }
as_app() { sudo -u "$APP_USER" -H "$@"; }

if [ "$(id -u)" -ne 0 ]; then
    echo "Run me with sudo: sudo bash $0"
    exit 1
fi

# Work from "/" (readable by everyone), NOT from the folder you started me in.
# Commands below run as the app user and inherit this directory. Started
# from /home/ubuntu (private on Ubuntu: drwxr-x---), `uv` failed with
# "failed to open file /home/ubuntu/uv.toml: Permission denied", because it
# looks for a config file in the current directory.
cd /

if grep -q "paste-a-generated-value-here\|paste-your-\|ep-xxxx" "$ENV_FILE"; then
    echo "$ENV_FILE still has placeholder values. Fill it in first: sudo nano $ENV_FILE"
    exit 1
fi

# Run one command the way systemd runs our services: same user, same folder,
# and the env file read by SYSTEMD's parser.
#
# Why not `set -a; . $ENV_FILE` in bash? Bash would treat the file as a
# script: an "&" in a database URL means "run in the background" there, and a
# "$" in a password would be expanded. (SpendWise's migration failed exactly
# like that.) systemd reads the file as plain KEY=value lines, so this sees
# exactly what the API sees.
#   --wait --pipe  wait for it, show its output here, return its exit code
#   --collect      clean up the temporary unit even if it fails
as_service() {
    systemd-run --quiet --wait --pipe --collect \
        --uid="$APP_USER" --gid="$APP_USER" \
        --working-directory="$APP_DIR" \
        --property=EnvironmentFile="$ENV_FILE" \
        --setenv=PATH="$APP_DIR/.venv/bin:/usr/local/bin:/usr/bin:/bin" \
        "$@"
}

# ------------------------------------------------------------------ 1. code
step "1/5 Pull the latest '$BRANCH' from GitHub"
before=$(as_app git -C "$APP_DIR" rev-parse --short HEAD)
as_app git -C "$APP_DIR" fetch --quiet origin "$BRANCH"
# --ff-only: refuse if the server's copy was edited or history was rewritten,
# instead of silently mixing changes. (Never edit code on the server.)
as_app git -C "$APP_DIR" merge --quiet --ff-only "origin/$BRANCH"
after=$(as_app git -C "$APP_DIR" rev-parse --short HEAD)
if [ "$before" = "$after" ]; then
    echo "Already up to date at $after (restarting anyway)."
else
    echo "$before -> $after:"
    as_app git -C "$APP_DIR" log --oneline "$before..$after"
fi

# -------------------------------------------------------------- 2. packages
step "2/5 Install packages"
as_app uv pip install --quiet --python "$APP_DIR/.venv/bin/python" -r "$APP_DIR/requirements.txt"
echo "Done."

# ------------------------------------------------------------ 3. migrations
# Migrate ONCE, BEFORE the new code starts (never at startup: the API and
# any worker would race each other).
step "3/5 Database migrations${AFTER_MIGRATE_LABEL:+ + $AFTER_MIGRATE_LABEL}"
as_service "$APP_DIR/.venv/bin/alembic" upgrade head
# A failure here doesn't stop the deploy: the migrations already ran, so the
# new code must still be restarted. It's reported again at the end, and the
# script then exits with an error.
after_failed=()
for command in "${AFTER_MIGRATE[@]}"; do
    echo "--- $command"
    # shellcheck disable=SC2086  # the command's words, split on purpose
    if ! as_service $command; then
        echo "!!! FAILED: $command (the deploy goes on; see above)"
        after_failed+=("$command")
    fi
done

# --------------------------------------------------------------- 4. restart
step "4/5 Restart ${UNITS[*]}"
systemctl restart "${UNITS[@]}"
echo "Restarted."

# ---------------------------------------------------------------- 5. health
step "5/5 Health check"
for _ in $(seq 1 30); do
    if body=$(curl -sf "$HEALTH_URL"); then
        if grep -q "$HEALTH_OK" <<< "$body"; then
            echo "Healthy: $body"
            for unit in "${UNITS[@]}"; do
                systemctl is-active --quiet "$unit" || { echo "But $unit is not running:"; journalctl -u "$unit" -n 40 --no-pager; exit 1; }
            done
            echo
            echo "Deployed $after. Logs: sudo journalctl -u ${UNITS[0]} -f"
            domain=$(grep -m1 -o 'server_name [^;]*' /etc/nginx/sites-available/apis 2>/dev/null | awk '{print $2}' || true)
            if [ -n "$domain" ]; then
                echo "Public URL: https://$domain/$APP_PATH/   (docs: /$APP_PATH/docs)"
            fi
            if [ "${#after_failed[@]}" -gt 0 ]; then
                echo
                echo "!!! The app is running, but these commands after the migrations failed:"
                printf '    %s\n' "${after_failed[@]}"
                echo "    Fix the cause, then run deploy.sh again (it is safe to repeat)."
                exit 1
            fi
            exit 0
        fi
    fi
    sleep 2
done

echo "NOT healthy after 60 s. Last response: ${body:-none}"
echo "--- last API log lines:"
journalctl -u "${UNITS[0]}" -n 40 --no-pager || true
exit 1
