#!/usr/bin/env bash
# Start the hosted site, or restart it if it is running:
#
#   sudo deploy/restart.sh
#
# - Stopped (by deploy/stop.sh, or partly, like a killed worker): starts what is not running.
# - Running: also restarts the coordinator and the workers, which clears their memory.
#   Caddy keeps running; visitors get an error page for the few seconds this takes.
#
# It uses the image already built and compiles only if that is missing. After a `git pull`,
# run deploy/setup.sh instead, which rebuilds. Changes to deploy/.env take effect here.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
COMPOSE=(docker compose -f "$ROOT/deploy/compose.yml")
ENV_FILE="$ROOT/deploy/.env"

step() { printf '\n==> %s\n' "$*"; }
fail() { printf '\nerror: %s\n' "$*" >&2; exit 1; }

[ -f "$ENV_FILE" ] || fail "deploy/.env is missing: set the site up first with sudo deploy/setup.sh"
docker info > /dev/null 2>&1 || fail "cannot reach Docker: run it with sudo (sudo deploy/restart.sh)"
DOMAIN="$(sed -n 's/^DOMAIN=//p' "$ENV_FILE" | tail -n 1)"
[ -n "$DOMAIN" ] || fail "deploy/.env sets no DOMAIN"

if [ -n "$("${COMPOSE[@]}" ps --services --status running)" ]; then
    step "Restarting the coordinator and the workers"
    "${COMPOSE[@]}" restart coordinator worker-1 worker-2 worker-3
fi

step "Starting everything that is not running"
if docker image inspect mini-calcite > /dev/null 2>&1; then
    "${COMPOSE[@]}" up -d --wait
else
    echo "the mini-calcite image is missing: building it first (this takes several minutes)"
    "${COMPOSE[@]}" up -d --wait --build
fi
"${COMPOSE[@]}" ps

step "Checking https://$DOMAIN/"
# Caddy's own certificate for localhost is not trusted, so skip the check of it there.
INSECURE=""
[ "$DOMAIN" != "localhost" ] || INSECURE="--insecure"
for _ in $(seq 1 30); do
    if curl -fsS $INSECURE --max-time 5 "https://$DOMAIN/health" > /dev/null 2>&1; then
        cat << EOF

Running:
    https://$DOMAIN/            front page
    https://$DOMAIN/console     query console

Stop it with: sudo deploy/stop.sh
EOF
        exit 0
    fi
    sleep 2
done
fail "the containers run, but https://$DOMAIN/ did not answer within a minute.
       See: docker compose -f deploy/compose.yml logs caddy coordinator"
