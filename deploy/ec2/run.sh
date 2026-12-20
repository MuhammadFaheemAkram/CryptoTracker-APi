#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# RUN a one-off command of CryptoTracker with the server's settings
# (/etc/cryptotracker/cryptotracker.env), as the cryptotracker user, in /opt/cryptotracker/cryptotracker-api.
#
#     sudo bash /opt/cryptotracker/cryptotracker-api/deploy/ec2/run.sh <command> [arguments]
#
# A module name runs with "python -m". Examples:
#     sudo bash /opt/cryptotracker/cryptotracker-api/deploy/ec2/run.sh scripts.check_fcm
#     sudo bash /opt/cryptotracker/cryptotracker-api/deploy/ec2/run.sh scripts.seed_demo_data
#     sudo bash /opt/cryptotracker/cryptotracker-api/deploy/ec2/run.sh alembic current
#     sudo bash /opt/cryptotracker/cryptotracker-api/deploy/ec2/run.sh alembic current
# ---------------------------------------------------------------------------

set -euo pipefail

APP_USER="cryptotracker"
APP_DIR="/opt/cryptotracker/cryptotracker-api"
ENV_FILE="/etc/cryptotracker/cryptotracker.env"

if [ "$(id -u)" -ne 0 ]; then
    echo "Run me with sudo: sudo bash $0 $*" >&2
    exit 1
fi
if [ "$#" -eq 0 ]; then
    sed -n '3,/^# ---/p' "$0" | sed 's/^# \{0,1\}//; /^---/d'
    exit 1
fi

# "scripts.create_admin" (a module name) means "python -m scripts.create_admin",
# with the project's own Python. systemd-run looks a bare command name up in
# ITS OWN path, not in --setenv=PATH below, so a command from the virtual
# environment ("python", "alembic") is given with its full path.
if [[ "$1" != */* && "$1" == *.* && "$1" != *.py ]]; then
    set -- "$APP_DIR/.venv/bin/python" -m "$@"
elif [[ "$1" != */* && -x "$APP_DIR/.venv/bin/$1" ]]; then
    set -- "$APP_DIR/.venv/bin/$1" "${@:2}"
fi

# Same user, folder, settings and sandbox-free environment as the service,
# with a terminal attached, so a script can ask questions (passwords).
pty="--pipe"
if [ -t 0 ] && [ -t 1 ]; then
    pty="--pty"
fi
exec systemd-run --quiet --wait --collect "$pty" \
    --uid="$APP_USER" --gid="$APP_USER" \
    --working-directory="$APP_DIR" \
    --property=EnvironmentFile="$ENV_FILE" \
    --setenv=PATH="$APP_DIR/.venv/bin:/usr/local/bin:/usr/bin:/bin" \
    "$@"
