#!/usr/bin/env bash
# Turn the whole hosted site off and on again, for when something is stuck:
#
#   sudo deploy/reboot.sh
#
# It removes every container (Caddy, the coordinator and the workers) as deploy/stop.sh does,
# then creates them fresh with deploy/restart.sh. Like those, it keeps the built image, the
# data and Caddy's certificates, and compiles nothing: after a `git pull`, run setup.sh.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
COMPOSE=(docker compose -f "$ROOT/deploy/compose.yml")

step() { printf '\n==> %s\n' "$*"; }
fail() { printf '\nerror: %s\n' "$*" >&2; exit 1; }

[ -f "$ROOT/deploy/.env" ] || fail "deploy/.env is missing: set the site up first with sudo deploy/setup.sh"
docker info > /dev/null 2>&1 || fail "cannot reach Docker: run it with sudo (sudo deploy/reboot.sh)"

step "Removing every container"
# Never add -v: the caddy-data volume holds the HTTPS certificates.
"${COMPOSE[@]}" down --remove-orphans

# Nothing runs now, so restart.sh only starts everything again.
exec "$ROOT/deploy/restart.sh"
