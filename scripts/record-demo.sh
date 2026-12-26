#!/usr/bin/env bash
# Records a worker being killed while it runs jobs, and draws the animated
# picture in the README from what PostgreSQL held at each moment.
#
# Usage: scripts/record-demo.sh   (about a minute and a half; needs Go and Docker)
set -euo pipefail
cd "$(dirname "$0")/.."
export COMPOSE_PROJECT_NAME=jobqueue-record API_PORT="" WEB_PORT="" # any free ports
jobs=400
tmp="$(mktemp -d)"
compose() { docker compose --progress quiet "$@"; }
sql() { compose exec -T postgres psql -U jobqueue -Atq "$@"; }
cleanup() {
  # shellcheck disable=SC2046 # one word for each process
  kill $(jobs -p) 2>/dev/null || true
  compose --profile tools down --volumes --timeout 1 >/dev/null 2>&1 || true
  rm -rf "$tmp"
}
trap cleanup EXIT

compose up --build --detach >/dev/null 2>&1 || { echo "FAIL: the system did not start"; exit 1; }
sql -c "CREATE TABLE killed (worker text)"
# Tenants of the check share the load. Its verdict expects no crash, so it is
# not used; the count at the end is.
compose run --rm --no-deps -T check slow -n "$jobs" -each 4s -wait 4m >"$tmp/check" 2>&1 &
until [[ "$(sql -c "SELECT count(*) = $jobs FROM jobs")" == t ]]; do sleep 0.2; done
sql >"$tmp/recording" <<'SQL' &
SELECT json_build_object('at', extract(epoch FROM clock_timestamp()),
  'waiting', (SELECT count(*) FROM jobs WHERE status = 'queued'),
  'done', (SELECT count(*) FROM jobs WHERE status = 'succeeded'),
  'expired', (SELECT count(*) FROM job_attempts WHERE outcome = 'lease_expired'),
  'running', (SELECT json_object_agg(w, n) FROM (SELECT a.w, (SELECT count(*) FROM jobs WHERE status = 'running' AND lease_owner = a.w) AS n
     FROM (SELECT DISTINCT worker_id AS w FROM job_attempts) a) r),
  'killed', COALESCE((SELECT worker FROM killed), '')) \watch 0.5
SQL
sleep 8
victim="$(sql -c "SELECT lease_owner FROM jobs WHERE status = 'running' GROUP BY 1 ORDER BY count(*) DESC, 1 LIMIT 1")"
docker kill --signal KILL "$victim" >/dev/null
sql -c "INSERT INTO killed VALUES ('$victim')"
for _ in $(seq 1 600); do
  [[ "$(sql -c "SELECT count(*) = $jobs FROM jobs WHERE status = 'succeeded'")" == t ]] && break
  sleep 0.2
done
sleep 1
result="$(sql -c "SELECT count(*) FILTER (WHERE status = 'succeeded') || ' of ' || count(*) FROM jobs")"
[[ "$result" == "$jobs of $jobs" ]] || { echo "FAIL: only $result jobs finished"; exit 1; }
# Moments that show nothing new make the file larger for no reason.
grep '^{' "$tmp/recording" | awk '{ key = $0; sub(/"at" : [0-9.]+/, "", key); if (key != last) print; last = key }' >"$tmp/moments"
go run ./scripts/animate <"$tmp/moments" >docs/images/worker-killed.svg
echo "PASS: $result jobs finished; wrote docs/images/worker-killed.svg from $(wc -l <"$tmp/moments" | tr -d ' ') moments"
