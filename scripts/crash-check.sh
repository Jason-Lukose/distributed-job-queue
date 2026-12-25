#!/usr/bin/env bash
# Kills the only worker with SIGKILL while it is running jobs, starts it again,
# and checks that every accepted job still finished. Each run uses its own
# containers and database, which are removed afterwards.
#
# Usage: scripts/crash-check.sh <run name>
set -euo pipefail
cd "$(dirname "$0")/.."

export COMPOSE_PROJECT_NAME="jobqueue-crash-$1"
export API_PORT="" # any free port, so runs do not collide
export WORKER_LEASE=5s WORKER_HEARTBEAT=1s # shorter than normal, to finish sooner
sql() { docker compose exec -T postgres psql -U jobqueue -Atc "$1"; }
cleanup() { docker compose --profile tools down --volumes --timeout 1 >/dev/null 2>&1; }
trap cleanup EXIT

docker compose up --detach --wait postgres >/dev/null 2>&1
docker compose up --detach api worker testserver >/dev/null 2>&1

docker compose run --rm -T check load -n 300 -expect-crash &
check=$!

# Wait until the worker is part way through, with jobs running.
for _ in $(seq 1 300); do
  state="$(sql "SELECT (count(*) FILTER (WHERE status = 'succeeded') >= 50
                        AND count(*) FILTER (WHERE status = 'running') > 0) FROM jobs")"
  [[ "$state" == t ]] && break
  sleep 0.1
done
[[ "$state" == t ]] || { echo "worker never got part way through"; exit 1; }

docker compose kill --signal KILL worker >/dev/null 2>&1
echo "worker killed with jobs left running: $(sql "SELECT count(*) FROM jobs WHERE status = 'running'")"
sleep 2
docker compose start worker >/dev/null 2>&1
wait "$check"
