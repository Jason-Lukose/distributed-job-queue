#!/usr/bin/env bash
# Breaks one part of the system while it is busy and checks that every accepted
# job still finishes. Each check also proves that the failure interrupted
# something; otherwise a pass would mean nothing. Every run uses its own
# containers and data, which are removed afterwards.
#
# Usage: scripts/failure-check.sh <check> <run number>
#   workers     F-1  kill half of the workers for good
#   kafka       F-2  stop Kafka for 60 seconds
#   postgres    F-3  kill PostgreSQL and start it again
#   pause       F-4  freeze a worker past its leases, and send late results
#   duplicates  F-5  send every Kafka message twice
#   kafka-wipe, scheduler, publisher
set -euo pipefail
cd "$(dirname "$0")/.."

export COMPOSE_PROJECT_NAME="jobqueue-fail-$1-$2"
export API_PORT="" WEB_PORT="" # any free ports, so runs do not collide
# Short leases finish sooner; few slots keep jobs waiting and running for longer.
export WORKER_LEASE=5s WORKER_HEARTBEAT=1s WORKER_CONCURRENCY=2
# How fast F-1 recovers is only worth measuring with the real settings.
[[ "$1" != workers ]] || export WORKER_LEASE=30s WORKER_HEARTBEAT=10s
# F-4 needs late results, not late heartbeats. These jobs take a second, so with
# this setting they end before their first heartbeat.
[[ "$1" != pause ]] || export WORKER_LEASE=15s WORKER_HEARTBEAT=5s
case "$1" in
  # Steady load: half of the workers can keep up with it.
  workers | kafka | postgres | pause | duplicates) WORKER_CONCURRENCY=10 ;;
  # The backlog must still clear well within a minute; see the end.
  publisher) WORKER_CONCURRENCY=6 ;;
esac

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

args=(-n 300)
# 30 jobs a second, for long enough to include the failure and the recovery.
case "$1" in
  workers) args=(-n 2100 -over 70s -wait 4m -expect-crash) ;;
  kafka) args=(-n 2700 -over 90s -wait 5m) ;;
  postgres) args=(-n 1200 -over 40s -wait 4m -outage) ;;
  pause) args=(-n 2100 -over 70s -wait 4m -expect-crash) ;;
  duplicates) args=(-n 1200 -over 40s -wait 4m) ;;
  scheduler) args+=(-expect-crash) ;;
esac
if [[ "$1" == duplicates ]]; then
  # The publisher then sends each message twice, a moment apart.
  sql "CREATE FUNCTION twice() RETURNS trigger LANGUAGE plpgsql AS
         \$\$ BEGIN INSERT INTO outbox (job_id) VALUES (NEW.job_id); RETURN NULL; END \$\$;
       CREATE TRIGGER twice AFTER INSERT ON outbox FOR EACH ROW
         WHEN (pg_trigger_depth() = 0) EXECUTE FUNCTION twice()" >/dev/null
fi
load "${args[@]}" &
first=$!
until_true "the system to be busy" "SELECT count(*) FILTER (WHERE status = 'succeeded') >= 30
  AND count(DISTINCT lease_owner) >= 3 FROM jobs"

# Worker IDs are container IDs, so these are workers that hold jobs right now.
busy_workers() { # <how many>
  sql "SELECT lease_owner FROM jobs WHERE status = 'running' GROUP BY 1 ORDER BY count(*) DESC LIMIT $1"
}
kill_busy_workers() { # <how many>
  local ids=""
  for _ in $(seq 1 100); do
    ids="$(busy_workers "$1")"
    [[ "$(grep -c . <<<"$ids")" == "$1" ]] && break
    sleep 0.1
  done
  [[ "$(grep -c . <<<"$ids")" == "$1" ]] || die "fewer than $1 workers were busy"
  xargs docker kill --signal KILL <<<"$ids" >/dev/null
}

# While one part is down, submissions must still be accepted and wait safely.
submit_during_outage() {
  load -n 200 &
  second=$!
  until_true "submissions to queue up" "SELECT count(*) >= 200 FROM outbox"
  echo "announcements waiting while $1 is down: $(sql "SELECT count(*) FROM outbox")"
}

now() { sql "SELECT clock_timestamp()"; }

second=""
failed_at=""
case "$1" in
  workers)
    failed_at="$(now)"
    kill_busy_workers 2
    echo "killed 2 of 4 workers, for good"
    ;;
  kafka)
    compose kill --signal KILL kafka
    sleep 60
    waiting="$(sql "SELECT count(*) FROM outbox")"
    echo "announcements waiting after 60 s without Kafka: $waiting"
    ((waiting >= 1200)) || die "submissions did not continue while Kafka was down"
    failed_at="$(now)"
    compose start kafka
    ;;
  postgres)
    compose kill --signal KILL postgres
    sleep 5
    compose start postgres
    ;;
  pause)
    # Freezing stops every thread at once, as a long pause of the machine would.
    # The clock goes on, so afterwards the worker is late without knowing it.
    until_true "a busy worker" "SELECT count(*) > 0 FROM jobs WHERE status = 'running'"
    victim="$(busy_workers 1)"
    since="$(date -u '+%Y-%m-%dT%H:%M:%SZ')"
    docker pause "$victim" >/dev/null
    until_true "others to finish the frozen worker's jobs" "SELECT count(*) > 0 AND bool_and(j.status = 'succeeded' OR j.status = 'dead')
      FROM jobs j JOIN job_attempts a ON a.job_id = j.id WHERE a.worker_id = '$victim' AND a.outcome = 'lease_expired'"
    [[ "$(sql "SELECT count(*) FROM jobs WHERE status = 'running' AND lease_owner = '$victim'")" == 0 ]] ||
      die "the frozen worker still holds a job"
    docker unpause "$victim" >/dev/null
    echo "froze a worker until others had finished its jobs"
    # That worker sees on its own clock that it is late. A clock can also stand
    # still, as when a virtual machine is suspended. So freeze it again, end its
    # leases in PostgreSQL, and let it go while it still trusts them.
    for _ in $(seq 1 10); do
      until_true "the worker to be busy again" "SELECT count(*) > 0 FROM jobs WHERE status = 'running' AND lease_owner = '$victim'"
      docker pause "$victim" >/dev/null
      sql "UPDATE jobs SET lease_expires_at = now() WHERE status = 'running' AND lease_owner = '$victim'" >/dev/null
      until_true "its jobs to be taken away" "SELECT count(*) = 0 FROM jobs WHERE status = 'running' AND lease_owner = '$victim'"
      docker unpause "$victim" >/dev/null
      sleep 1.5
      ! docker logs --since "$since" "$victim" 2>&1 | grep 'result rejected' >/dev/null || break
    done
    ;;
  duplicates) ;;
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

# What must be true of each formal test, beyond that no job was lost.
case "$1" in
  workers)
    # The next attempt of each job that a killed worker was running.
    read -r lost again < <(sql "SELECT count(*) || ' ' || round(extract(epoch FROM max(n.started_at) - '$failed_at'), 1)
      FROM job_attempts a CROSS JOIN LATERAL (SELECT min(started_at) AS started_at FROM job_attempts
        WHERE job_id = a.job_id AND fencing_token > a.fencing_token) n WHERE a.outcome = 'lease_expired'")
    slow="$(sql "SELECT COALESCE(round(extract(epoch FROM max(started_at) - '$failed_at'), 1), 0) FROM (
      SELECT j.created_at, min(a.started_at) AS started_at FROM jobs j JOIN job_attempts a ON a.job_id = j.id GROUP BY j.id) s
      WHERE started_at > '$failed_at' AND started_at - created_at > interval '1 second'")"
    echo "recovery:              all $lost lost jobs running again after $again s; no job waited over 1 s after $slow s"
    [[ -n "$again" ]] || die "no lost job ran again"
    awk -v t="$again" 'BEGIN { exit !(t <= 60) }' || die "recovery took longer than two leases (60 s)"
    awk -v t="$slow" 'BEGIN { exit !(t <= 90) }' || die "the backlog took more than 30 s longer to clear"
    ;;
  kafka)
    echo "recovery:              backlog of the outage started within $(sql "SELECT round(extract(epoch FROM max(s) - '$failed_at'), 1)
      FROM (SELECT min(a.started_at) AS s FROM jobs j JOIN job_attempts a ON a.job_id = j.id
        WHERE j.created_at < '$failed_at' GROUP BY j.id) x") s of Kafka's return"
    ;;
  postgres)
    restarts="$(compose ps -aq api publisher scheduler worker | xargs docker inspect --format '{{.RestartCount}} {{.State.Running}}' | sort | uniq -c)"
    [[ "$(awk '{ print $2, $3 }' <<<"$restarts")" == "0 true" ]] || die "a service did not survive the outage: $restarts"
    echo "recovery:              no service restarted"
    ;;
  pause)
    log="$(docker logs --since "$since" "$victim" 2>&1)"
    # A late worker can learn of it in three ways, depending on what it does first.
    result="$(grep -c 'result rejected' <<<"$log" || true)"
    beat="$(grep -c 'lease lost or job cancelled' <<<"$log" || true)"
    clock="$(grep -c 'gave up recording' <<<"$log" || true)"
    echo "late results:          PostgreSQL refused $result results and $beat heartbeats; the worker itself gave up $clock"
    ((result > 0)) || die "no late result reached PostgreSQL, so this run proves nothing"
    after="$(sql "SELECT count(*) FROM job_attempts WHERE worker_id = '$victim' AND outcome = 'succeeded' AND started_at > '$since'")"
    echo "worked again:          $after jobs after it was unfrozen"
    ((after > 0)) || die "the worker did not recover"
    ;;
  duplicates)
    sent="$(compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 \
      --command-config /etc/kafka-client.properties --topic 'jobs.ready.*' |
      awk -F: '{ n += $3 } END { print n }')"
    jobs="$(sql "SELECT count(*) FROM jobs")"
    echo "messages:              $sent for $jobs jobs"
    ((sent >= 2 * jobs)) || die "messages were not sent twice"
    ;;
esac
twice="$(sql "SELECT count(*) FROM (SELECT job_id FROM job_attempts WHERE outcome = 'succeeded' GROUP BY 1 HAVING count(*) > 1) t")"
[[ "$twice" == 0 ]] || die "$twice jobs have more than one recorded completion"

if [[ -n "$second" ]]; then wait "$second"; fi

# The scheduler announces a job again if nobody claims it for a minute. That
# would hide a lost message, so a repeat is a failure, except after a wipe, where
# repeats are the point. Jobs sent while Kafka was down waited a minute anyway.
repeats="$(sql "SELECT count(*) FROM jobs WHERE dispatch_count > 1 AND created_at > '${failed_at:--infinity}'")"
echo "announced again:       $repeats"
if [[ "$1" == kafka-wipe ]]; then
  ((repeats > 0)) || die "the wipe lost no messages, so this run proves nothing"
elif ((repeats > 0)); then
  die "jobs needed a second announcement, so messages were lost"
fi
