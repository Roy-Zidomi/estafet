#!/usr/bin/env bash
# Sells a bus ticket while every server and every worker is killed. Needs a running demo: make demo
set -euo pipefail
cd "$(dirname "$0")/.."

say() { printf '\n\033[1m%s\033[0m\n' "$*"; }
compose() { docker compose --progress quiet "$@"; }
play() { compose run --rm --no-deps -T demo node src/demo.ts "$@"; }

say "1. A customer orders a ticket and pays."
order=$(play order)
echo "  $order is paid. The ticket service has the request, but has not answered yet."

say "2. kill -9 for both servers and both workers, in the middle of that step."
compose kill estafet worker

say "3. Nothing is running. The order only exists in PostgreSQL."
compose ps --all --format '  {{.Name}}: {{.Status}}' estafet worker
sleep "${PAUSE:-5}"

say "4. Servers and workers start again. Nobody tells them about the order."
compose up --detach --wait --no-build estafet worker

say "5. The order goes on where it was."
play watch "$order"
