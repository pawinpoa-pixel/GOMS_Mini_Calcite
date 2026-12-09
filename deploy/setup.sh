#!/usr/bin/env bash
# Set up and start the hosted cluster on a fresh Ubuntu or Debian server, in one command.
#
#   git clone https://github.com/pawinpoa-pixel/GOMS_Mini_Calcite.git mini-calcite
#   cd mini-calcite
#   sudo deploy/setup.sh sql.example.com      # a domain whose DNS points at this server
#   sudo deploy/setup.sh                      # or no domain: uses <ip>.sslip.io
#
# It installs Docker if needed, adds swap on small servers (compiling needs memory), opens
# ports 80 and 443 if ufw is on, generates the TPC-H data with DuckDB if it is missing, and
# starts deploy/compose.yml. Running it again is safe: after a `git pull`, it rebuilds and
# restarts what changed.
#
# Environment: TPCH_SCALE (default 0.1) picks the data size.
set -euo pipefail

SCALE="${TPCH_SCALE:-0.1}"
DUCKDB_VERSION="v2.0.1" # the version the golden results were checked with
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
COMPOSE=(docker compose -f "$ROOT/deploy/compose.yml")

step() { printf '\n==> %s\n' "$*"; }
fail() { printf '\nerror: %s\n' "$*" >&2; exit 1; }

[ "$(id -u)" -eq 0 ] || fail "run it with sudo: sudo deploy/setup.sh [domain]"
command -v apt-get > /dev/null || fail "this script supports Ubuntu and Debian only"

step "Checking the basic tools"
if ! command -v curl > /dev/null || ! command -v tar > /dev/null || ! command -v ss > /dev/null; then
    apt-get update -q
    apt-get install -y -q curl ca-certificates tar iproute2
fi

# The site's name: the argument, or a free <ip>.sslip.io name that resolves to this server.
IP="$(curl -4 -fsS --max-time 10 https://api.ipify.org)" || fail "could not find this server's public IPv4 address"
DOMAIN="${1:-${IP//./-}.sslip.io}"
RERUN="sudo deploy/setup.sh${1:+ $DOMAIN}" # how to run this again, for the summary
step "Site: https://$DOMAIN/ (this server is $IP)"

# Let's Encrypt only issues a certificate if the name already points here, and it limits
# failed attempts, so check before starting anything.
RESOLVED="$(getent ahostsv4 "$DOMAIN" | awk 'NR == 1 { print $1 }')"
[ "$RESOLVED" = "$IP" ] || fail "$DOMAIN resolves to '${RESOLVED:-nothing}', not $IP.
       Point its DNS A record at $IP, wait a few minutes, and run this again."

# Caddy needs ports 80 and 443 for itself.
if ss -ltnH '( sport = :80 or sport = :443 )' | grep -q .; then
    if ! "${COMPOSE[@]}" ps --services --status running 2> /dev/null | grep -qx caddy; then
        fail "another program already listens on port 80 or 443 (often nginx or apache):
       $(ss -ltnpH '( sport = :80 or sport = :443 )')"
    fi
fi

step "Installing Docker (if needed)"
if ! docker compose version > /dev/null 2>&1; then
    curl -fsSL https://get.docker.com | sh
fi
systemctl enable --now docker > /dev/null 2>&1 || true
docker compose version

step "Adding swap (if needed)"
MEMORY_MB="$(awk '/MemTotal/ { print int($2 / 1024) }' /proc/meminfo)"
if [ "$MEMORY_MB" -lt 3500 ] && [ -z "$(swapon --show --noheadings)" ]; then
    echo "only ${MEMORY_MB} MB of memory: adding a 4 GB swap file for the build"
    [ -f /swapfile ] || fallocate -l 4G /swapfile
    chmod 600 /swapfile
    mkswap /swapfile > /dev/null
    swapon /swapfile
    grep -q '^/swapfile ' /etc/fstab || echo '/swapfile none swap sw 0 0' >> /etc/fstab
else
    echo "not needed (${MEMORY_MB} MB of memory, swap: $(swapon --show --noheadings | wc -l) device(s))"
fi

step "Opening ports 80 and 443 (if ufw is on)"
if command -v ufw > /dev/null && ufw status | grep -q 'Status: active'; then
    ufw allow 80/tcp > /dev/null
    ufw allow 443/tcp > /dev/null
    ufw allow 443/udp > /dev/null
    echo "ufw now allows 80/tcp, 443/tcp and 443/udp"
else
    echo "ufw is not active; nothing to do"
fi
echo "If your provider has a firewall in its web dashboard, open ports 80 and 443 there too."

step "TPC-H data at scale $SCALE"
if [ -d "$ROOT/data/sf$SCALE/parquet" ]; then
    echo "already there: data/sf$SCALE"
else
    if ! command -v duckdb > /dev/null; then
        case "$(uname -m)" in
            x86_64) ARCH=amd64 ;;
            aarch64 | arm64) ARCH=arm64 ;;
            *) fail "no DuckDB download for $(uname -m)" ;;
        esac
        echo "downloading the DuckDB $DUCKDB_VERSION command-line tool ($ARCH)"
        curl -fsSL "https://github.com/duckdb/duckdb/releases/download/$DUCKDB_VERSION/duckdb-cli-linux-$ARCH.tar.gz" \
            | tar -xz -C /usr/local/bin duckdb
    fi
    "$ROOT/scripts/gen_tpch.sh" "$SCALE"
fi

step "Writing deploy/.env"
ENV_FILE="$ROOT/deploy/.env"
touch "$ENV_FILE"
# Keep any other settings (MAX_QUERIES, TIME_LIMIT, ...) and replace these two.
sed -i '/^DOMAIN=/d; /^TPCH_SCALE=/d' "$ENV_FILE"
printf 'DOMAIN=%s\nTPCH_SCALE=%s\n' "$DOMAIN" "$SCALE" >> "$ENV_FILE"
cat "$ENV_FILE"

# Files made by root here belong to whoever ran sudo, so they can edit them without it.
if [ -n "${SUDO_USER:-}" ]; then
    chown "$SUDO_USER": "$ENV_FILE"
    chown -R "$SUDO_USER": "$ROOT/data"
fi

step "Building and starting the cluster (the first build takes several minutes)"
"${COMPOSE[@]}" up -d --build --wait
"${COMPOSE[@]}" ps

step "Waiting for the HTTPS certificate"
for _ in $(seq 1 30); do
    if curl -fsS --max-time 5 "https://$DOMAIN/health" > /dev/null 2>&1; then
        cat << EOF

Done. The site is up:

    https://$DOMAIN/            front page
    https://$DOMAIN/console     query console

Useful commands, from $ROOT:
    docker compose -f deploy/compose.yml logs caddy       certificate problems
    docker compose -f deploy/compose.yml kill worker-2    kill a worker live
    git pull && $RERUN    update after a push
    docker compose -f deploy/compose.yml down             stop (never add -v)

A rented server bills until you delete it in the provider's dashboard.
EOF
        exit 0
    fi
    sleep 4
done
fail "the cluster runs, but https://$DOMAIN/ did not answer within 2 minutes.
       See: docker compose -f deploy/compose.yml logs caddy"
