#!/usr/bin/env bash
# Stop the hosted site: removes the Caddy, coordinator and worker containers, so nothing runs
# until deploy/restart.sh starts it again (also not after a reboot of the server).
#
#   sudo deploy/stop.sh
#
# It keeps the built image, the TPC-H data, deploy/.env and Caddy's HTTPS certificates, so
# starting again takes seconds and compiles nothing.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
COMPOSE=(docker compose -f "$ROOT/deploy/compose.yml")

fail() { printf '\nerror: %s\n' "$*" >&2; exit 1; }

[ -f "$ROOT/deploy/.env" ] || fail "deploy/.env is missing, so the site was never set up here (see deploy/setup.sh)"
docker info > /dev/null 2>&1 || fail "cannot reach Docker: run it with sudo (sudo deploy/stop.sh)"

# Never add -v: the caddy-data volume holds the certificates, and Let's Encrypt issues only
# a few new ones a week.
"${COMPOSE[@]}" down

cat << EOF

Stopped: the site is offline. Start it again with: sudo deploy/restart.sh
The server itself still bills while it exists, even when powered off: only deleting it in
the provider's dashboard stops that.
EOF
