#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# ONE-TIME setup of the CryptoTracker API on an Ubuntu EC2 instance, next to the
# other APIs (or alone, on a fresh one).
# Safe to run again: every step checks first and skips what's already done.
#
# SEVERAL APIs, ONE SERVER: every API gets its own path on the same domain,
# through one shared Nginx site (nginx-apis.conf):
#     https://<domain>/spendwise/...       SpendWise-APi      127.0.0.1:8000
#     https://<domain>/movieexplorer/...   MovieExplorer-APi  127.0.0.1:8001
#     https://<domain>/evently/...         Evently-APi        127.0.0.1:8002
#     https://<domain>/momentum/...        Momentum-APi       127.0.0.1:8004
#     https://<domain>/connecthub/...      ConnectHub-APi     127.0.0.1:8006
#     https://<domain>/devjourney/...      DevJourney-APi     127.0.0.1:8008
#     https://<domain>/roamready/...       RoamReady-APi      127.0.0.1:8010
#     https://<domain>/tracklite/...       TrackLite-SDK      127.0.0.1:8012
#     https://<domain>/flagkit/...         FlagKit-SDK        127.0.0.1:8014
#     https://<domain>/cryptotracker/...   CryptoTracker-APi  127.0.0.1:8016
# The setup scripts all follow the same pattern, so they can run in any order.
#
# On a server where SpendWise still answers on "/" (set up before the shared
# site), run SpendWise's updated setup_server.sh FIRST: it moves SpendWise to
# /spendwise/ and creates the shared site. This script stops and says so.
#
# On the server (as the default `ubuntu` user):
#     curl -fsSLo setup_cryptotracker.sh https://raw.githubusercontent.com/MuhammadFaheemAkram/CryptoTracker-APi/main/deploy/ec2/setup_server.sh
#     sudo bash setup_cryptotracker.sh
#
# Optional settings (put them before `bash`, e.g. sudo BRANCH=deploy/ec2 bash setup_cryptotracker.sh):
#     DOMAIN     the name Nginx answers to. Default: the one the shared site
#                already uses, else <public-ip>.sslip.io, read from the
#                instance metadata
#     REPO_URL   default: the public GitHub repository
#     BRANCH     default: main
#     SKIP_SWAP  1 = don't create a swap file
#
# What it does (docs/DEPLOY_EC2.md explains each step):
#   1. system updates + git, Nginx, certbot, Redis (shared by the APIs)
#   2. a 2 GB swap file (safety net for a small instance; skipped if there)
#   3. uv (installs Python 3.15 without compiling it; skipped if there)
#   4. the `cryptotracker` system user
#   5. the code in /opt/cryptotracker/cryptotracker-api + its virtual environment
#   6. /etc/cryptotracker/cryptotracker.env (secrets, you fill it in)
#   7. the systemd services (cryptotracker-api, cryptotracker-ingester, cryptotracker-worker)
#   8. the shared Nginx site + CryptoTracker's /cryptotracker/ path (127.0.0.1:8016)
#   9. the first deploy, if the secrets are already filled in
# ---------------------------------------------------------------------------

set -euo pipefail   # stop on errors, on unset variables, and on failures inside pipes

REPO_URL="${REPO_URL:-https://github.com/MuhammadFaheemAkram/CryptoTracker-APi.git}"
BRANCH="${BRANCH:-main}"
APP_NAME="CryptoTracker"
APP_USER="cryptotracker"
APP_HOME="/opt/cryptotracker"
APP_DIR="$APP_HOME/cryptotracker-api"
ENV_DIR="/etc/cryptotracker"
ENV_FILE="$ENV_DIR/cryptotracker.env"
PYTHON_VERSION="${PYTHON_VERSION:-3.15}"
APP_PATH="cryptotracker"      # https://<domain>/cryptotracker/...
APP_PORT=8016        # must match cryptotracker-api.service and nginx-location-cryptotracker.conf
UNITS=("cryptotracker-api" "cryptotracker-ingester" "cryptotracker-worker")
WRITABLE_DIRS=()   # relative to APP_DIR
NEEDS_REDIS="yes"
SECRETS_HINT="DATABASE_URL + JWT_SECRET_KEY"

step() { echo; echo "==> $*"; }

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

# The old single-API SpendWise site answers on "/" for the same domain and
# would clash with the shared site. SpendWise's own setup_server.sh moves it
# (and SpendWise) over; doing it from here would take SpendWise offline.
if [ -e /etc/nginx/sites-enabled/spendwise ]; then
    cat <<EOT
SpendWise still uses its old Nginx site (it answers on "/").
Move it to the shared site first, with SpendWise's updated setup script:
    sudo bash /opt/spendwise/spendwise-api/deploy/ec2/setup_server.sh
then run me again. Nothing was changed.
EOT
    exit 1
fi

# ---------------------------------------------------------------- 1. packages
step "1/9 System updates and packages (git, nginx, certbot${NEEDS_REDIS:+, redis})"
export DEBIAN_FRONTEND=noninteractive   # never stop to ask questions
apt-get update -q
apt-get upgrade -y -q
apt-get install -y -q git curl ca-certificates nginx certbot python3-certbot-nginx jq
if [ -n "$NEEDS_REDIS" ]; then
    # ONE Redis for every API on this server, each with its own database
    # number (REDIS_URL=redis://127.0.0.1:6379/<n> in the secrets file).
    # Ubuntu's package listens on 127.0.0.1 only and starts at boot.
    apt-get install -y -q redis-server
    systemctl enable --now redis-server
    echo "Redis: $(redis-cli ping)"
fi

# ------------------------------------------------------------------- 2. swap
# A t3.micro has 1 GB of RAM. Swap = disk space the kernel can use when RAM
# runs out. Slow, but far better than the kernel killing an API (OOM killer)
# during a `pip install` peak. swappiness=10: use it only when really needed.
step "2/9 Swap file"
if [ "${SKIP_SWAP:-0}" = "1" ]; then
    echo "SKIP_SWAP=1, skipping."
elif [ -n "$(swapon --show)" ]; then
    echo "Swap already exists:"; swapon --show
else
    fallocate -l 2G /swapfile
    chmod 600 /swapfile
    mkswap /swapfile
    swapon /swapfile
    echo "/swapfile none swap sw 0 0" >> /etc/fstab   # keep it after a reboot
    echo "vm.swappiness=10" > /etc/sysctl.d/99-swappiness.conf
    sysctl -q vm.swappiness=10
    echo "Created a 2 GB swap file."
fi

# --------------------------------------------------------------------- 3. uv
# Ubuntu's own Python is older than the 3.15 we develop with. uv downloads a
# ready-made Python 3.15 (no compiling) and installs packages fast and with
# little memory.
step "3/9 uv (Python installer and package manager)"
if command -v uv >/dev/null 2>&1; then
    echo "uv already installed: $(uv --version)"
else
    curl -LsSf https://astral.sh/uv/install.sh | env UV_INSTALL_DIR=/usr/local/bin UV_NO_MODIFY_PATH=1 sh
fi

# -------------------------------------------------------------- 4. app user
# A SYSTEM user: no password, no login shell, no sudo. The API runs as this
# user, so a compromised API can't touch the rest of the server.
step "4/9 The '$APP_USER' system user"
if id "$APP_USER" >/dev/null 2>&1; then
    echo "User exists."
else
    useradd --system --create-home --home-dir "$APP_HOME" --shell /usr/sbin/nologin "$APP_USER"
    echo "Created user $APP_USER (home $APP_HOME)."
fi

# Run a command as the app user, with its own HOME (where uv keeps Python).
as_app() { sudo -u "$APP_USER" -H "$@"; }

# ------------------------------------------------------------- 5. code + venv
step "5/9 Code and virtual environment"
if [ -d "$APP_DIR/.git" ]; then
    # Update it NOW, not only in deploy.sh: the steps below copy the systemd
    # units and Nginx files from this folder, so they must be the new ones.
    as_app git -C "$APP_DIR" fetch --quiet origin "$BRANCH"
    as_app git -C "$APP_DIR" merge --quiet --ff-only "origin/$BRANCH"
    echo "Code already cloned in $APP_DIR, now at $(as_app git -C "$APP_DIR" rev-parse --short HEAD)."
else
    as_app git clone --branch "$BRANCH" "$REPO_URL" "$APP_DIR"
fi
if [ -x "$APP_DIR/.venv/bin/python" ]; then
    echo "Virtual environment exists: $("$APP_DIR/.venv/bin/python" --version)"
else
    as_app uv venv --python "$PYTHON_VERSION" "$APP_DIR/.venv"
fi
as_app uv pip install --quiet --python "$APP_DIR/.venv/bin/python" -r "$APP_DIR/requirements.txt"
# Folders the app writes to while running (the systemd units allow writing
# there and nowhere else in the code folder).
for dir in "${WRITABLE_DIRS[@]}"; do
    as_app mkdir -p "$APP_DIR/$dir"
done
echo "Packages installed."

# ---------------------------------------------------------------- 6. secrets
step "6/9 Secrets file $ENV_FILE"
mkdir -p "$ENV_DIR"
if [ -f "$ENV_FILE" ]; then
    echo "Exists (not touched)."
else
    cp "$APP_DIR/deploy/ec2/$APP_USER.env.example" "$ENV_FILE"
    echo "Created from the template. You must fill it in (see the end of this output)."
fi
# root may write, the app's group may read, nobody else sees it.
chown root:"$APP_USER" "$ENV_DIR" "$ENV_FILE"
chmod 750 "$ENV_DIR"
chmod 640 "$ENV_FILE"

# ---------------------------------------------------------------- 7. systemd
step "7/9 systemd services: ${UNITS[*]}"
for unit in "${UNITS[@]}"; do
    cp "$APP_DIR/deploy/ec2/$unit.service" /etc/systemd/system/
done
systemctl daemon-reload                      # re-read the unit files
systemctl enable "${UNITS[@]}"               # start at every boot
echo "Enabled ${UNITS[*]}."

# ------------------------------------------------------------------ 8. nginx
# ONE shared site for every API on this server (nginx-apis.conf), and one
# small file per API in /etc/nginx/apis.d/ with its path (location block).
step "8/9 Nginx: the shared site + the /$APP_PATH/ path"
SITE=/etc/nginx/sites-available/apis
OLD_SITE=/etc/nginx/sites-available/spendwise   # before: one site = one API on "/"
LOCATION_FILE="/etc/nginx/apis.d/$APP_PATH.conf"

# All the names after `server_name` (first server block) in an Nginx file.
server_names_of() { grep -m1 -oE 'server_name[[:space:]]+[^;]+' "$1" | awk '{$1=""; sub(/^ +/, ""); print}'; }

# sslip.io understands the IP with dashes (3-120-45-6.sslip.io) and with dots
# (3.120.45.6.sslip.io). Nginx answers to BOTH, so `certbot --nginx -d` finds
# the site with either one. (With only the dashed name, a certificate asked
# for the dotted name failed: "Could not automatically find a matching server
# block".) This adds the other spelling of every sslip name it's given.
with_both_sslip_spellings() {
    local n ip=() out=()
    for n in "$@"; do
        out+=("$n")
        if [[ $n =~ ^([0-9]+)[.-]([0-9]+)[.-]([0-9]+)[.-]([0-9]+)\.sslip\.io$ ]]; then
            ip=("${BASH_REMATCH[@]:1:4}")
            out+=("${ip[0]}-${ip[1]}-${ip[2]}-${ip[3]}.sslip.io" "${ip[0]}.${ip[1]}.${ip[2]}.${ip[3]}.sslip.io")
        fi
    done
    printf '%s\n' "${out[@]}" | awk '!seen[$0]++' | xargs
}

# 8a. Which names? Keep the ones this server already uses, if any.
if [ -n "${DOMAIN:-}" ]; then
    SERVER_NAMES=$(with_both_sslip_spellings "$DOMAIN")
elif [ -f "$SITE" ]; then
    SERVER_NAMES=$(server_names_of "$SITE")
elif [ -f "$OLD_SITE" ]; then
    # shellcheck disable=SC2046  # split the names on purpose
    SERVER_NAMES=$(with_both_sslip_spellings $(server_names_of "$OLD_SITE"))
else
    # Ask the instance metadata service (IMDSv2: get a token first, then use it).
    # 169.254.169.254 is only reachable from inside the instance.
    token=$(curl -sf -X PUT "http://169.254.169.254/latest/api/token" \
        -H "X-aws-ec2-metadata-token-ttl-seconds: 60" || true)
    public_ip=$(curl -sf -H "X-aws-ec2-metadata-token: $token" \
        "http://169.254.169.254/latest/meta-data/public-ipv4" || true)
    if [ -z "$public_ip" ]; then
        echo "Couldn't read the public IP. Run again with DOMAIN=... in front of bash."
        exit 1
    fi
    # 3.120.45.6 -> 3-120-45-6.sslip.io and 3.120.45.6.sslip.io
    SERVER_NAMES=$(with_both_sslip_spellings "${public_ip//./-}.sslip.io")
fi
DOMAIN=${SERVER_NAMES%% *}   # the first name, for messages and URLs

# 8b. The shared site (created by whichever API is set up first).
if [ -f "$SITE" ]; then
    # Certbot adds the HTTPS part to this file, so never overwrite it.
    echo "Shared site exists for: $SERVER_NAMES (not touched)."
else
    sed "s/__DOMAIN__/$SERVER_NAMES/g" "$APP_DIR/deploy/ec2/nginx-apis.conf" > "$SITE"
    echo "Created the shared site for: $SERVER_NAMES"
fi
ln -sf "$SITE" /etc/nginx/sites-enabled/apis


# 8d. This API's path. Ours alone, so it's always replaced with the repo's copy.
mkdir -p /etc/nginx/apis.d
install -m 644 "$APP_DIR/deploy/ec2/nginx-location-$APP_PATH.conf" "$LOCATION_FILE"
echo "Installed $LOCATION_FILE (/$APP_PATH/ -> 127.0.0.1:$APP_PORT)."

rm -f /etc/nginx/sites-enabled/default        # Ubuntu's "Welcome to nginx" page
nginx -t -q                                   # check the config before using it
systemctl enable --now nginx                  # running now and after every reboot
systemctl reload nginx                        # pick up the changes

# 8e. HTTPS. A certificate that the old site used is still on disk, but the
#     new shared site doesn't use it yet: put it back in (no new certificate,
#     no questions; certbot reuses the account you made the first time).
#     The certificate may be under either sslip spelling, so look for each.
SERVER_NAMES=$(server_names_of "$SITE")
for name in $SERVER_NAMES; do
    [ -d "/etc/letsencrypt/live/$name" ] && { DOMAIN=$name; break; }
done
if [ -d "/etc/letsencrypt/live/$DOMAIN" ] && ! grep -q ssl_certificate "$SITE"; then
    if certbot --nginx -d "$DOMAIN" --reinstall --redirect --non-interactive; then
        echo "HTTPS is back on for $DOMAIN."
    else
        echo "Couldn't put the certificate back. Run: sudo certbot --nginx -d $DOMAIN"
    fi
fi


# -------------------------------------------------------- 9. first deploy?
step "9/9 First deploy"
if grep -q "paste-a-generated-value-here\|paste-your-\|ep-xxxx" "$ENV_FILE"; then
    cat <<EOT
The secrets file still has placeholder values, so nothing was started yet.

Next steps:
  1. sudo nano $ENV_FILE          ($SECRETS_HINT)
  2. sudo bash $APP_DIR/deploy/ec2/deploy.sh
EOT
    if ! grep -q ssl_certificate "$SITE"; then
        echo "  3. sudo certbot --nginx -d $DOMAIN"
    fi
else
    bash "$APP_DIR/deploy/ec2/deploy.sh"
    if ! grep -q ssl_certificate "$SITE"; then
        echo
        echo "HTTPS: sudo certbot --nginx -d $DOMAIN"
    fi
fi
echo
echo "$APP_NAME lives at: https://$DOMAIN/$APP_PATH/   (docs: https://$DOMAIN/$APP_PATH/docs)"
