#!/usr/bin/env bash
# Measures speed at a fixed rate on a fresh copy of the system, and prints the
# result with the details needed to repeat it.
#
# Usage: scripts/bench.sh <submissions a second> <time, such as 60s>
#   DISK_MS=3  time added to every flush to disk. Docker on a Mac reports a flush
#            as done after about 0.07 ms, before the data is on the physical
#            disk, which takes about 3 ms on this one. Timers round up, so 3 gives
#            about 4 ms. 0 adds nothing.
#   ANALYZE=0  do not refresh PostgreSQL's row counts before the run
#   API_CONNS=20  database connections of the API
#   WATCH=0  do not record CPU and PostgreSQL activity
#   K6=1     use k6 instead of our own load generator
set -euo pipefail
cd "$(dirname "$0")/.."
rate="$1" length="$2" watch="${WATCH:-1}" disk="${DISK_MS:-3}"

export COMPOSE_PROJECT_NAME=jobqueue-bench COMPOSE_FILE=compose.yaml:deploy/bench/compose.yaml
export API_PORT="" WEB_PORT="" # any free ports
export DISK_US=$((disk * 1000))
# Keeps count of every statement.
[[ "$watch" != 1 ]] || export PG_PRELOAD=pg_stat_statements

compose() { docker compose --progress quiet "$@"; }
sql() { compose exec -T postgres psql -U jobqueue -At -F ' ' "$@"; }
tmp="$(mktemp -d)"
cleanup() {
  # shellcheck disable=SC2046 # one word for each process
  kill $(jobs -p) 2>/dev/null || true
  compose --profile tools down --volumes --timeout 1 >/dev/null 2>&1 || true
  rm -rf "$tmp"
}
trap cleanup EXIT

changed=""
[[ -z "$(git status --porcelain)" ]] || changed=" with uncommitted changes"
echo "date:      $(date -u '+%Y-%m-%d %H:%M UTC')"
echo "commit:    $(git rev-parse --short HEAD)$changed"
echo "hardware:  $(sysctl -n machdep.cpu.brand_string 2>/dev/null || uname -m); $(docker info --format \
  'Docker {{.ServerVersion}} with {{.NCPU}} CPUs and {{.MemTotal}} bytes of memory')"
echo "command:   DISK_MS=$disk WATCH=$watch K6=${K6:-0} ANALYZE=${ANALYZE:-1} API_CONNS=${API_CONNS:-20} scripts/bench.sh $rate $length"
echo "workers:   ${WORKERS:-4} with ${WORKER_CONCURRENCY:-8} slots each"

compose build postgres >/dev/null 2>&1 || { echo "FAIL: could not build the slow disk"; exit 1; }

compose up --detach ${WORKERS:+--scale "worker=$WORKERS"} >/dev/null 2>&1 ||
  { echo "FAIL: the system did not start"; exit 1; }
if [[ "$watch" == 1 ]]; then
  sql -c "CREATE EXTENSION pg_stat_statements" >/dev/null
  # Without names, it includes the load generator, which starts later.
  docker stats --format '{{.Name}} {{.CPUPerc}}' >"$tmp/cpu" 2>/dev/null &
  # What each busy connection is waiting for, twice a second.
  sql >"$tmp/waits" 2>/dev/null <<'SQL' &
SELECT COALESCE(wait_event_type || ':' || wait_event, 'running') FROM pg_stat_activity
WHERE backend_type = 'client backend' AND state = 'active' AND pid <> pg_backend_pid() \watch 0.5
SQL
fi

echo
code=0
if [[ "${K6:-0}" == 1 ]]; then
  compose run --rm --no-deps -T check bench -rate 100 -for 5s -wait 5m >/dev/null # warm up
  # One tenant for every 50 jobs a second, each with its own key. The keys go to
  # k6 through the environment, so they are neither shown nor in the arguments.
  tenants=()
  for ((i = 0; i < (rate < 50 ? 1 : rate / 50); i++)); do tenants+=("k6-$i"); done
  KEYS="$(compose run --build --rm --no-deps -T keys create -name bench "${tenants[@]}" 2>/dev/null | awk '{ print $NF }')"
  [[ -n "$KEYS" ]] || { echo "FAIL: could not make API keys"; exit 1; }
  export KEYS
  compose run --rm --no-deps -T -e RATE="$rate" -e LENGTH="$length" k6 run --quiet /k6.js || code=$?
else
  compose run --rm --no-deps -T check bench -rate "$rate" -for "$length" -wait 60m \
    -analyze="${ANALYZE:-1}" || code=$?
fi

if [[ "$watch" == 1 ]]; then
  echo -e "\nCPU, average of the busiest half of the samples (100% is one core):"
  tr -d '%' <"$tmp/cpu" | sed 's/\x1b\[[0-9;]*[A-Za-z]//g; s/-run-[0-9a-f]*//' | sed -n 's/^jobqueue-bench-//p' |
    awk 'NF == 2 && $2 ~ /^[0-9.]+$/' |
    sort -k1,1 -k2,2nr | awk '
      function show() { for (i = 1; i <= (n + 1) / 2; i++) t += v[i]; printf "%7.0f%%  %s\n", t / int((n + 1) / 2), name; t = 0 }
      $1 != name { if (n) show(); n = 0; name = $1 } { v[++n] = $2 } END { if (n) show() }' | sort -nr
  echo -e "\nWhat busy PostgreSQL connections were doing (share of samples):"
  grep -E '^[A-Za-z]+(:[A-Za-z]+)?$' "$tmp/waits" | sort | uniq -c | sort -nr |
    awk '{ n[NR] = $1; w[NR] = $2; t += $1 } END { for (i = 1; i <= NR && i <= 8; i++) printf "%6.0f%%  %s\n", 100 * n[i] / t, w[i] }'
  echo -e "\nStatements that took the most time:\n  total s    calls  mean ms  statement"
  sql -F '|' -c "SELECT round(total_exec_time / 1000), calls, round(mean_exec_time::numeric, 2),
      left(regexp_replace(query, '\s+', ' ', 'g'), 90)
    FROM pg_stat_statements WHERE query !~* 'pg_stat' ORDER BY total_exec_time DESC LIMIT 8" |
    awk -F '|' '{ printf "%9s %8s %8s  %s\n", $1, $2, $3, $4 }'
  echo -e "\nWrite-ahead log:"
  sql -c "SELECT pg_size_pretty(wal_bytes) || ' written, ' || (SELECT sum(xact_commit) FROM pg_stat_database) || ' commits, '
    || (SELECT sum(fsyncs) FROM pg_stat_io WHERE object = 'wal') || ' waits for the disk' FROM pg_stat_wal"
fi
exit "$code"
