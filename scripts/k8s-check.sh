#!/usr/bin/env bash
# Checks the running local cluster under load.
#
# Usage: scripts/k8s-check.sh scale|alert|network|upgrade
#   scale    a burst of slow jobs adds workers, running jobs keep them, and
#            their number goes back to the minimum
#   alert    stopped workers and a dead job each raise an alert in Alertmanager
#   network  the network rules refuse a stranger and let the right pods in
#   upgrade  F-6: from the previous release to this version, with a node drained,
#            while jobs arrive. FROM=<commit> names another version to start from
set -euo pipefail
source "$(dirname "$0")/k8s.sh"
exists || die "no cluster named $CLUSTER: run make k8s-up"

release_dir="" made_monitoring=""
HPA=keda-hpa-jobqueue-worker
trap 'code=$?; cleanup; [[ $code == 0 ]] || diagnose; exit $code' EXIT
cleanup() { :; }

jobs_in() { echo "SELECT count(*) FROM jobs WHERE status = '$1'" | sql; }
hpa() { kc get hpa "$HPA" -o jsonpath="{.status.$1}"; }
workers() { kc get deployment jobqueue-worker -o jsonpath='{.status.readyReplicas}'; }

scale() {
  [[ "$(workers)" == 2 ]] || die "start from 2 workers, not $(workers)"
  local started=$SECONDS peak=0 full=0 busy=0 queued running wanted state age
  # Enough to fill 12 workers once, and longer than the 30 s that Kubernetes
  # waits before removing workers, so that a wrong signal shows.
  start_check slow -n 96 -each 90s -wait 6m
  echo " time  queued  running  workers wanted"
  while state="$(check_state)"; [[ "$state" != *Complete* && "$state" != *Failed* ]]; do
    age=$((SECONDS - started))
    IFS='|' read -r queued running < <(echo "SELECT count(*) FILTER (WHERE status = 'queued'),
      count(*) FILTER (WHERE status = 'running') FROM jobs" | sql)
    wanted="$(hpa desiredReplicas)"
    printf '%4ds  %6d  %7d  %14d\n' "$age" "$queued" "$running" "$wanted"
    ((wanted <= peak)) || peak=$wanted
    # Kafka counts only waiting jobs, so these fail if running ones are ignored.
    if ((age >= 45 && queued + running == 96)); then
      full=$((full + 1))
      ((wanted == 12)) || die "$wanted workers wanted for 96 unfinished jobs"
    fi
    if ((queued == 0 && running > 0)); then
      busy=$((busy + 1))
      ((wanted * 8 >= running)) || die "$wanted workers wanted for $running running jobs"
    fi
    sleep 3
  done
  finish_check
  ((full >= 5 && busy >= 2)) || die "too few samples to prove anything ($full, $busy)"
  for _ in $(seq 1 80); do
    [[ "$(hpa desiredReplicas)" == 2 && "$(workers)" == 2 ]] && break
    sleep 2
  done
  [[ "$(workers)" == 2 ]] || die "still $(workers) workers"
  echo "PASS: 2 -> $peak -> 2 workers in $((SECONDS - started)) s"
}

firing() { # <alert>
  kc get --raw "/api/v1/namespaces/monitoring/services/monitoring-alertmanager:9093/proxy/api/v2/alerts?active=true&filter=alertname=$1" |
    grep -q "\"alertname\":\"$1\""
}

alert() {
  # With KEDA paused, nothing brings the workers back.
  cleanup() { kc annotate scaledobject jobqueue-worker autoscaling.keda.sh/paused-replicas- >/dev/null; }
  local started=$SECONDS name
  for name in JobsWaitingTooLong JobsDying; do
    if firing "$name"; then die "$name is already firing"; fi
  done
  # The worker that records the dead job is stopped seconds later. The alert must
  # not depend on it.
  start_check dead -n 1
  finish_check
  kc annotate scaledobject jobqueue-worker autoscaling.keda.sh/paused-replicas=0 --overwrite >/dev/null
  kc wait --for=delete pod -l app.kubernetes.io/component=worker --timeout=90s >/dev/null
  start_check slow -n 1 -each 1ms -wait 6m
  # Backdate the job, to test the alert without first waiting two minutes.
  for _ in $(seq 1 30); do [[ "$(jobs_in queued)" == 0 ]] || break; sleep 1; done
  echo "UPDATE jobs SET run_at = run_at - interval '3 minutes' WHERE status = 'queued'" | sql
  for name in JobsDying JobsWaitingTooLong; do
    for _ in $(seq 1 90); do firing "$name" && break; sleep 2; done
    firing "$name" || die "$name did not reach Alertmanager"
    echo "$name reached Alertmanager after $((SECONDS - started)) s"
  done
  cleanup
  finish_check
  echo "PASS: both alerts arrived, and the job ran once workers were back"
}

# A pod that only waits, with whatever labels, to try connections from.
probe_pod() { # <namespace> <name> <labels as YAML>
  kc -n "$1" apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: $2, labels: $3}
spec:
  automountServiceAccountToken: false
  terminationGracePeriodSeconds: 0
  nodeSelector: {node-role.kubernetes.io/control-plane: ""}
  tolerations: [{key: node-role.kubernetes.io/control-plane, effect: NoSchedule}]
  containers:
    - name: probe
      image: postgres:18.7-alpine
      command: [sleep, "600"]
YAML
}

network() {
  local wrong=0 postgres kafka api web
  cleanup() {
    kc delete pod -l test=netpol --ignore-not-found >/dev/null
    kc -n monitoring delete pod -l test=netpol --ignore-not-found >/dev/null 2>&1
    [[ -z "$made_monitoring" ]] || kc delete namespace monitoring >/dev/null
  }
  if ! kc get namespace monitoring >/dev/null 2>&1; then
    kc create namespace monitoring >/dev/null
    made_monitoring=yes
  fi
  probe_pod "$NS" stranger '{test: netpol}'
  probe_pod "$NS" as-check '{test: netpol, app.kubernetes.io/name: check}'
  probe_pod "$NS" as-worker '{test: netpol, app.kubernetes.io/name: jobqueue, app.kubernetes.io/component: worker}'
  probe_pod "$NS" as-api '{test: netpol, app.kubernetes.io/name: jobqueue, app.kubernetes.io/component: api}'
  probe_pod monitoring as-prometheus '{test: netpol}'
  kc wait --for=condition=Ready pod -l test=netpol --timeout=60s >/dev/null
  kc -n monitoring wait --for=condition=Ready pod -l test=netpol --timeout=60s >/dev/null

  # Addresses, so that a failed name lookup cannot look like a refusal.
  ip_of() { kc get pods -l "$1" --field-selector=status.phase=Running -o jsonpath='{.items[0].status.podIP}'; }
  postgres="$(ip_of app.kubernetes.io/name=postgres)"
  kafka="$(ip_of app.kubernetes.io/name=kafka)"
  api="$(ip_of app.kubernetes.io/component=api,app.kubernetes.io/instance=jobqueue)"
  web="$(ip_of app.kubernetes.io/component=web,app.kubernetes.io/instance=jobqueue)"

  attempt() { # <want: open|blocked> <pod> <address> <port> <what>
    local got=blocked ns="$NS"
    [[ "$2" != as-prometheus ]] || ns=monitoring
    kc -n "$ns" exec "$2" -- nc -z -w 3 "$3" "$4" >/dev/null 2>&1 && got=open
    printf '%-14s -> %-24s %-8s (expected %s)\n' "$2" "$5 $4" "$got" "$1"
    [[ "$got" == "$1" ]] || wrong=$((wrong + 1))
  }
  attempt open as-check "$postgres" 5432 PostgreSQL
  attempt open as-api "$postgres" 5432 PostgreSQL
  attempt blocked stranger "$postgres" 5432 PostgreSQL
  attempt blocked as-prometheus "$postgres" 5432 PostgreSQL
  attempt open as-worker "$kafka" 9094 Kafka
  attempt blocked as-api "$kafka" 9094 Kafka
  attempt blocked as-check "$kafka" 9094 Kafka
  attempt blocked stranger "$kafka" 9094 Kafka
  attempt open stranger "$api" 50052 "API (any pod may)"
  attempt open as-prometheus "$api" 9090 "API metrics"
  attempt blocked stranger "$api" 9090 "API metrics"
  attempt blocked stranger "$web" 8081 "status page"
  [[ $wrong == 0 ]] || die "$wrong connections did not go as expected"
  echo "PASS: the network rules let in only those they name"
}

pods() { kc get pods -l app.kubernetes.io/instance=jobqueue --field-selector=status.phase=Running -o jsonpath='{range .items[*]}{.metadata.uid}{"\n"}{end}' | sort; }
schema() { echo "SELECT max(version_id) FROM goose_db_version" | sql; }
wait_for_running_jobs() { for _ in $(seq 1 60); do (($(jobs_in running) == 0)) || break; sleep 1; done; }

# Upgrading from the version without login and TLS takes two steps around the
# chart upgrade. First PostgreSQL and Kafka accept old and new clients alike, and
# the API keeps its old listener (api.insecurePort). Once every client speaks TLS
# and has a key, all three doors are shut again.
open_both_doors() {
  say "PostgreSQL and Kafka: also accept connections without TLS"
  # These restart both. Kafka loses its messages and topics; the migration that
  # the chart upgrade runs makes the topics again, and PostgreSQL, the messages.
  sed 's/^\( *\)hostssl/\1host   /' deploy/local/postgres.yaml | kc apply -f - >/dev/null
  sed -e 's|TLS://:9094,|PLAINTEXT://:9092,TLS://:9094,|' \
    -e 's|TLS://kafka\.jobqueue|PLAINTEXT://kafka.jobqueue.svc.cluster.local:9092,TLS://kafka.jobqueue|' \
    -e 's|,TLS:SSL|,PLAINTEXT:PLAINTEXT,TLS:SSL|' \
    -e 's|port: 9094}\]|port: 9094}, {name: plain, port: 9092}]|' \
    deploy/local/kafka.yaml | kc apply -f - >/dev/null
  wait_for_infrastructure >/dev/null
}

shut_old_doors() { # <helm arguments of the new release>...
  say "shutting the old doors, under load from a client with TLS and a key"
  start_check load -n 1500 -over 90s -wait 10m -graceful
  wait_for_running_jobs
  # Kafka restarts once more and the chart upgrade makes its topics again.
  infrastructure >/dev/null
  # PostgreSQL does not restart. It reads the new rules once the file has them,
  # which takes the kubelet up to a minute or so.
  local i
  for i in $(seq 1 90); do
    kc exec statefulset/postgres -- sh -c '! grep -q "^ *host " /etc/jobqueue/hba/pg_hba.conf' 2>/dev/null && break
    sleep 2
  done
  [[ $i -lt 90 ]] || die "PostgreSQL's new rules did not arrive"
  [[ "$(echo "SELECT pg_reload_conf()" | sql)" == t ]] || die "PostgreSQL did not reload"
  helm_ upgrade jobqueue "$CHART" "$@" --set api.insecurePort=0 >/dev/null
  finish_check
}

# The old client, which has neither TLS nor a key, must now get nowhere.
old_client_fails() { # <manifest> <image> <port>
  local state
  sed "s|jobqueue-api:50051|jobqueue-api:$3|" "$1" >"$release_dir/old-check.yaml"
  run_job "$release_dir/old-check.yaml" check "$2" smoke -wait 20s
  state="$(wait_for_job check)"
  echo "old client, port $3: $(kc logs job/check | tail -1)"
  [[ "$state" == *Failed* ]] || die "the old client still works on port $3"
}

prove_doors_shut() { # <old manifest> <old image>
  say "proving that only TLS and a key are accepted now"
  old_client_fails "$1" "$2" 50051
  old_client_fails "$1" "$2" 50052
  local refusal plain
  # shellcheck disable=SC2016 # expanded inside the pod
  refusal="$(kc exec statefulset/postgres -- sh -c \
    'PGPASSWORD="$POSTGRES_PASSWORD" psql "host=127.0.0.1 user=jobqueue dbname=jobqueue sslmode=disable" -c "SELECT 1" 2>&1' 2>/dev/null || true)"
  echo "PostgreSQL without TLS: ${refusal##*FATAL:  }"
  [[ "$refusal" == *"no encryption"* ]] || die "PostgreSQL did not refuse a connection without TLS"
  plain="$(echo "SELECT count(*) FROM pg_stat_ssl s JOIN pg_stat_activity a USING (pid)
    WHERE NOT s.ssl AND a.client_addr IS NOT NULL" | sql)"
  echo "network sessions to PostgreSQL without TLS: $plain"
  [[ "$plain" == 0 ]] || die "a session without TLS is still open"
  if kc exec deployment/kafka -- nc -z localhost 9092 >/dev/null 2>&1; then die "Kafka still listens without TLS"; fi
  echo "Kafka without TLS: nothing listens on port 9092"
  start_check smoke
  finish_check
}

upgrade() {
  local started before after stayed old s file login="" image tags new_tags=() old_tags=() pids=() extra=() load_flags=()
  old="$(git rev-parse --short "${FROM:-$(git log --merges --first-parent -n 1 --format=%H HEAD^)}")"
  release_dir="$(mktemp -d)"
  cleanup() { kc uncordon "$CLUSTER-worker" >/dev/null; rm -rf "$release_dir"; }
  kc get crd scaledobjects.keda.sh >/dev/null 2>&1 || extra=("${WITHOUT_ADDONS[@]}")

  say "building $old"
  git archive "$old" | tar -x -C "$release_dir"
  grep -q insecurePort "$release_dir/deploy/chart/jobqueue/values.yaml" && login=yes
  for s in api publisher scheduler worker migrate check web; do
    grep -q " AS $s$" "$release_dir/Dockerfile" || continue
    docker build --quiet --target "$s" -t "jobqueue-$s:$old" "$release_dir" >/dev/null & pids+=($!)
  done
  for s in "${pids[@]}"; do wait "$s"; done
  for s in api publisher scheduler worker migrate web; do
    image="$(current "$s")"
    load workers "$image" >/dev/null 2>&1
    new_tags+=(--set-string "image.tags.$s=${image##*:}")
    docker image inspect "jobqueue-$s:$old" >/dev/null 2>&1 || continue
    load workers "jobqueue-$s:$old" >/dev/null 2>&1
    old_tags+=(--set-string "image.tags.$s=$old")
  done

  say "going back to $old"
  # Its own PostgreSQL and Kafka settings, and its chart with its local values.
  kc delete -f deploy/local/netpol.yaml --ignore-not-found >/dev/null
  for file in postgres kafka netpol; do
    [[ ! -e "$release_dir/deploy/local/$file.yaml" ]] || kc apply -f "$release_dir/deploy/local/$file.yaml" >/dev/null
  done
  wait_for_infrastructure >/dev/null
  helm_ upgrade jobqueue "$release_dir/deploy/chart/jobqueue" --reset-values -f "$release_dir/deploy/local/values.yaml" \
    ${extra[@]+"${extra[@]}"} "${old_tags[@]}" --wait=watcher --wait-for-jobs --timeout 4m >/dev/null
  # Undo newer migrations too, so that the upgrade has to run them under load.
  for file in $(ls -r migrations/*.sql); do
    [[ ! -e "$release_dir/$file" ]] || continue
    { sed '1,/^-- +goose Down/d' "$file"
      echo "DELETE FROM goose_db_version WHERE version_id = $((10#$(basename "$file" | cut -d_ -f1)));"; } | sql
  done
  local old_schema
  old_schema="$(schema)"

  # An old client sends the load, as real ones would during an upgrade. Without
  # login, PostgreSQL has to restart, so calls fail for a while and are repeated,
  # and a result that could not be recorded in time costs a lease: that job runs
  # again. Otherwise no lease may expire.
  if [[ -n "$login" ]]; then load_flags=(-graceful); else load_flags=(-outage); fi
  started=$SECONDS
  before="$(pods)"
  run_job "$release_dir/deploy/local/check.yaml" check "jobqueue-check:$old" \
    load -n 6000 -over 240s -wait 12m "${load_flags[@]}"
  wait_for_running_jobs

  local new=(--reset-values -f deploy/local/values.yaml ${extra[@]+"${extra[@]}"} "${new_tags[@]}"
    --wait=watcher --wait-for-jobs --timeout 4m)
  tags=("${new[@]}")
  if [[ -n "$login" ]]; then
    infrastructure >/dev/null
  else
    open_both_doors
    tags+=(--set api.insecurePort=50051)
    echo "both doors open after $((SECONDS - started)) s"
  fi
  local restarted
  restarted="$(echo "SELECT clock_timestamp()" | sql)"
  say "upgrading to this version"
  helm_ upgrade jobqueue "$CHART" "${tags[@]}" >/dev/null
  echo "upgraded after $((SECONDS - started)) s; schema version $old_schema to $(schema)"
  [[ "$(schema)" == "$((10#$(ls migrations/*.sql | tail -1 | xargs basename | cut -d_ -f1)))" ]] || die "the migrations did not run"
  say "draining $CLUSTER-worker"
  kc drain "$CLUSTER-worker" --ignore-daemonsets --delete-emptydir-data --timeout=180s | grep evicted
  echo "drained after $((SECONDS - started)) s"

  after="$(pods)"
  stayed="$(comm -12 <(echo "$before") <(echo "$after") | grep -c . || true)"
  [[ "$stayed" == 0 ]] || die "$stayed old pods are still running"
  [[ -z "$(check_state)" ]] || die "the load ended before the drain did, so this run proves nothing"
  finish_check
  # Workers replaced by the rollout and the drain must have stopped cleanly.
  local expired
  expired="$(echo "SELECT count(*) FROM job_attempts WHERE outcome = 'lease_expired' AND started_at > '$restarted'" | sql)"
  echo "leases expired among attempts started after that: $expired"
  [[ "$expired" == 0 ]] || die "a worker did not stop cleanly"

  if [[ -z "$login" ]]; then
    shut_old_doors "${new[@]}"
    prove_doors_shut "$release_dir/deploy/local/check.yaml" "jobqueue-check:$old"
  fi
  echo "PASS: upgraded from $old and drained a node while jobs arrived"
}

case "${1:-}" in
  scale | alert | network | upgrade) "$1" ;;
  *) die "usage: scripts/k8s-check.sh scale|alert|network|upgrade" ;;
esac
