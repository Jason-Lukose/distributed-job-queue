#!/usr/bin/env bash
# Breaks one part of the system while it is busy and checks that every accepted
# job still finishes. Each check also proves that the failure interrupted
# something; otherwise a pass would mean nothing. Every run uses its own
# containers and data, which are removed afterwards.
#
# Usage: scripts/failure-check.sh workers|kafka|kafka-wipe|scheduler|publisher <run number>
set -euo pipefail
cd "$(dirname "$0")/.."

export COMPOSE_PROJECT_NAME="jobqueue-fail-$1-$2"
export API_PORT="" # any free port, so runs do not collide
# Short leases finish sooner; few slots keep jobs waiting and running for longer.
export WORKER_LEASE=5s WORKER_HEARTBEAT=1s WORKER_CONCURRENCY=2
# With an outage, the backlog must still clear well within a minute; see the end.
case "$1" in kafka | publisher) WORKER_CONCURRENCY=6 ;; esac

compose() { docker compose --progress quiet "$@"; }
sql() { compose exec -T postgres psql -U jobqueue -Atc "$1"; }
load() { compose run --rm --no-deps -T check load "$@"; }
die() { echo "FAIL: $*"; exit 1; }
cleanup() { compose --profile tools down --volumes --timeout 1 >/dev/null 2>&1 || true; }
trap cleanup EXIT

# until_true <what> <SQL returning t or f>
until_true() {
  for _ in $(seq 1 300); do
    [[ "$(sql "$2")" == t ]] && return
    sleep 0.1
  done
  die "timed out waiting for $1"
}

# The scheduler that holds the lock, as a container ID. Workers hold advisory
# locks too, but theirs have two keys, which PostgreSQL shows as objsubid 2.
leader() {
  local ip
  ip="$(sql "SELECT host(client_addr) FROM pg_stat_activity JOIN pg_locks USING (pid)
             WHERE locktype = 'advisory' AND objsubid = 1 AND granted LIMIT 1")"
  [[ -n "$ip" ]] || return 0
  compose ps -q scheduler | xargs docker inspect --format \
    '{{.Id}} {{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' | awk -v ip="$ip" '$2 == ip { print $1 }'
}

compose up --detach >/dev/null 2>&1 || die "the system did not start"

expect=()
[[ "$1" == workers || "$1" == scheduler ]] && expect=(-expect-crash)
load -n 300 ${expect[@]+"${expect[@]}"} &
first=$!
until_true "the system to be busy" "SELECT count(*) FILTER (WHERE status = 'succeeded') >= 30
  AND count(DISTINCT lease_owner) >= 3 FROM jobs"

# Worker IDs are container IDs, so these are workers that hold jobs right now.
kill_busy_workers() {
  sql "SELECT lease_owner FROM jobs WHERE status = 'running' GROUP BY 1 ORDER BY count(*) DESC LIMIT $1" |
    xargs docker kill --signal KILL >/dev/null
}

# While one part is down, submissions must still be accepted and wait safely.
submit_during_outage() {
  load -n 200 &
  second=$!
  until_true "submissions to queue up" "SELECT count(*) >= 200 FROM outbox"
  echo "announcements waiting while $1 is down: $(sql "SELECT count(*) FROM outbox")"
}

second=""
case "$1" in
  workers)
    kill_busy_workers 2
    echo "killed 2 of 4 workers, for good"
    ;;
  kafka)
    compose kill --signal KILL kafka
    submit_during_outage kafka
    sleep 20
    compose start kafka
    ;;
  kafka-wipe)
    # A new container has an empty disk: no topic, no messages, no offsets.
    compose rm --stop --force kafka >/dev/null 2>&1
    submit_during_outage kafka
    compose up --detach --no-deps kafka >/dev/null 2>&1
    ;;
  publisher)
    compose kill --signal KILL publisher
    submit_during_outage "the publisher"
    compose start publisher
    ;;
  scheduler)
    old="$(leader)"
    [[ -n "$old" ]] || die "no scheduler is leading"
    docker kill --signal KILL "$old" >/dev/null
    # This worker's jobs can only come back through the new leader.
    kill_busy_workers 1
    new=""
    for _ in $(seq 1 100); do
      new="$(leader)"
      [[ -n "$new" && "$new" != "$old" ]] && break
      sleep 0.2
    done
    [[ -n "$new" && "$new" != "$old" ]] || die "no other scheduler took over"
    echo "leader ${old:0:12} killed; ${new:0:12} took over"
    ;;
  *) die "unknown check $1" ;;
esac

wait "$first"
if [[ -n "$second" ]]; then wait "$second"; fi

# The scheduler announces a job again if nobody claims it for a minute. That
# could hide a publisher that loses messages, so many repeats are a failure,
# except after a wipe, where they are the point.
repeats="$(sql "SELECT count(*) FROM jobs WHERE dispatch_count > 1")"
echo "announced again:       $repeats"
if [[ "$1" == kafka-wipe ]]; then
  ((repeats > 0)) || die "the wipe lost no messages, so this run proves nothing"
elif ((repeats > 30)); then
  die "too many jobs needed a second announcement"
fi
