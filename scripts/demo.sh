#!/usr/bin/env bash
# Runs the whole comparison: naive first, then resilient, against the same
# 5,000 seats with the same 10,000 shoppers. Watch http://localhost:3001 while it runs.
#
#   ./scripts/demo.sh            # 10,000 shoppers
#   VUS=2000 ./scripts/demo.sh   # a lighter run for a small laptop
set -euo pipefail
cd "$(dirname "$0")/.."

VUS="${VUS:-10000}"
mkdir -p results

echo "==> Starting the stack"
docker compose up -d --build --wait postgres redis worker resilient naive prometheus grafana
echo "    Grafana:    http://localhost:3001"
echo "    Prometheus: http://localhost:9090"

run() {
  local target="$1"
  echo "==> Resetting the ${target} sale"
  docker compose run --rm worker node src/reset.js "$target"
  echo "==> Stampede against the ${target} build (${VUS} shoppers)"
  # k6 exits non-zero when thresholds fail; for the naive run that is the point.
  docker compose run --rm k6 run -e TARGET="$target" -e VUS="$VUS" --tag testid="$target" /scripts/stampede.js || true
}

run naive
echo "==> Giving the naive build a moment, then restarting it"
sleep 15
docker compose restart naive
sleep 15
run resilient
sleep 10 # let the worker drain the payment queue and refresh its audit

echo "==> Scoreboard (from Postgres)"
docker compose run --rm worker node src/scoreboard.js
