#!/usr/bin/env bash
# Set up and start the hosted cluster on a fresh Ubuntu or Debian server, in one command.
#
#   git clone https://github.com/pawinpoa-pixel/GOMS_Mini_Calcite.git mini-calcite
#   cd mini-calcite
#   sudo deploy/setup.sh sql.example.com      # a domain whose DNS points at this server
#   sudo deploy/setup.sh                      # or no domain: uses <ip>.sslip.io
#
# It installs Docker if needed, adds swap on small servers and compiles fewer crates at once
# there (compiling needs memory), opens ports 80 and 443 if ufw is on, generates the TPC-H
# data with DuckDB if it is missing, and starts deploy/compose.yml. On a disk under 20 GB it
# then deletes the build cache. Running it again is safe: after a `git pull`, it rebuilds
# and restarts what changed.
#
# Environment (pass it after sudo: sudo TPCH_SCALE=0.01 deploy/setup.sh):
#   TPCH_SCALE   the data size (default 0.1)
#   BUILD_JOBS   crates compiled at once (default: one per 2 GB of memory, at most one per core)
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

step "Memory for the build: swap and parallel jobs"
MEMORY_MB="$(awk '/MemTotal/ { print int($2 / 1024) }' /proc/meminfo)"
DISK_MB="$(df -Pm / | awk 'NR == 2 { print $2 }')"
# Servers with under 3.5 GB of memory get a swap file: 4 GB, or 2 GB on a disk under 20 GB,
# which must also hold the build (about 4 GB).
if [ "$DISK_MB" -lt 20000 ]; then SWAP_MB=2048; else SWAP_MB=4096; fi
SWAP_FILE_MB=0
[ -f /swapfile ] && SWAP_FILE_MB=$(($(stat -c %s /swapfile) / 1048576))
OTHER_SWAP="$(swapon --show=NAME --noheadings | grep -vx /swapfile || true)"
if [ "$MEMORY_MB" -ge 3500 ]; then
    echo "no swap needed: ${MEMORY_MB} MB of memory"
elif [ -n "$OTHER_SWAP" ]; then
    echo "the server already has swap: $OTHER_SWAP"
elif [ "$SWAP_FILE_MB" -eq "$SWAP_MB" ]; then
    swapon --show=NAME --noheadings | grep -qx /swapfile || swapon /swapfile
    echo "already there: a $SWAP_MB MB /swapfile"
else
    # This also shrinks the 4 GB swap file that older versions made on small disks.
    if [ "$SWAP_FILE_MB" -gt 0 ]; then
        swapoff /swapfile 2> /dev/null || true
        rm -f /swapfile
    fi
    FREE_MB="$(df -Pm / | awk 'NR == 2 { print $4 }')"
    [ "$FREE_MB" -ge $((SWAP_MB + 4096)) ] || fail "only $FREE_MB MB of disk free, but the swap file ($SWAP_MB MB) and the build
       (about 4 GB) need $((SWAP_MB + 4096)) MB. Free some space or use a larger disk."
    echo "only ${MEMORY_MB} MB of memory: adding a $SWAP_MB MB swap file"
    fallocate -l "${SWAP_MB}M" /swapfile
    chmod 600 /swapfile
    mkswap /swapfile > /dev/null
    swapon /swapfile
    grep -q '^/swapfile ' /etc/fstab || echo '/swapfile none swap sw 0 0' >> /etc/fstab
fi

# Each crate compiled at once can need over 1 GB of memory, and running out makes the server
# swap until it stops responding: one job per 2 GB of memory, at most one per CPU core.
if [ -z "${BUILD_JOBS:-}" ]; then
    BUILD_JOBS=$((MEMORY_MB / 2048))
    [ "$BUILD_JOBS" -ge 1 ] || BUILD_JOBS=1
    [ "$BUILD_JOBS" -le "$(nproc)" ] || BUILD_JOBS="$(nproc)"
fi
echo "the build compiles $BUILD_JOBS crate(s) at once (change it with: sudo BUILD_JOBS=n deploy/setup.sh)"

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
# Keep any other settings (MAX_QUERIES, TIME_LIMIT, ...) and replace these three.
sed -i '/^DOMAIN=/d; /^TPCH_SCALE=/d; /^BUILD_JOBS=/d' "$ENV_FILE"
printf 'DOMAIN=%s\nTPCH_SCALE=%s\nBUILD_JOBS=%s\n' "$DOMAIN" "$SCALE" "$BUILD_JOBS" >> "$ENV_FILE"
cat "$ENV_FILE"

# Files made by root here belong to whoever ran sudo, so they can edit them without it.
if [ -n "${SUDO_USER:-}" ]; then
    chown "$SUDO_USER": "$ENV_FILE"
    chown -R "$SUDO_USER": "$ROOT/data"
fi

step "Building and starting the cluster (the first build takes several minutes)"
FREE_MB="$(df -Pm /var/lib | awk 'NR == 2 { print $4 }')"
[ "$FREE_MB" -ge 4096 ] || fail "only $FREE_MB MB of disk free, but the build needs about 4 GB.
       Free some space or use a larger disk."
"${COMPOSE[@]}" up -d --build --wait
"${COMPOSE[@]}" ps

# The Rust image and compiled code (about 3 GB) are only needed to build again.
if [ "$DISK_MB" -lt 20000 ]; then
    step "Freeing the build cache (the disk is under 20 GB)"
    docker builder prune -af | tail -n 1
    echo "the next update compiles everything again, so it takes as long as the first build"
fi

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
    sudo deploy/stop.sh                                   stop the site
    sudo deploy/restart.sh                                start it again, or restart it
    sudo deploy/reboot.sh                                 recreate every container
    git pull && $RERUN    update after a push

A rented server bills until you delete it in the provider's dashboard.
EOF
        exit 0
    fi
    sleep 4
done
fail "the cluster runs, but https://$DOMAIN/ did not answer within 2 minutes.
       See: docker compose -f deploy/compose.yml logs caddy"
