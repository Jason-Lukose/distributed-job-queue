#!/usr/bin/env bash
# Checks the running local cluster under load.
#
# Usage: scripts/k8s-check.sh scale|alert|upgrade
#   scale    a burst of slow jobs adds workers, running jobs keep them, and
#            their number goes back to the minimum
#   alert    stopped workers and a dead job each raise an alert in Alertmanager
#   upgrade  F-6: from the previous release to this version, with a node drained,
#            while jobs arrive. FROM=<commit> names another version to start from
set -euo pipefail
source "$(dirname "$0")/k8s.sh"
exists || die "no cluster named $CLUSTER: run make k8s-up"

release_dir=""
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

pods() { kc get pods -l app.kubernetes.io/instance=jobqueue --field-selector=status.phase=Running -o jsonpath='{range .items[*]}{.metadata.uid}{"\n"}{end}' | sort; }

upgrade() {
  local started before after stayed old values s file schema new_tags=() old_tags=() pids=()
  old="$(git rev-parse --short "${FROM:-$(git log --merges --first-parent -n 1 --format=%H HEAD^)}")"
  values="$(helm_ get values jobqueue -o json)"
  release_dir="$(mktemp -d)"
  cleanup() { kc uncordon "$CLUSTER-worker" >/dev/null; rm -rf "$release_dir"; }
  schema() { echo "SELECT max(version_id) FROM goose_db_version" | sql; }
  deploy() { # <chart> <image tags>...
    helm_ upgrade jobqueue "$1" -f - --reset-values --wait=watcher --wait-for-jobs --timeout 4m "${@:2}" \
      >/dev/null <<<"$values"
  }

  say "going back to $old"
  git archive "$old" | tar -x -C "$release_dir"
  for s in api publisher scheduler worker migrate; do
    docker build --quiet --target "$s" -t "jobqueue-$s:$old" "$release_dir" >/dev/null & pids+=($!)
  done
  for s in "${pids[@]}"; do wait "$s"; done
  for s in api publisher scheduler worker migrate; do
    docker tag "jobqueue-$s:local" "jobqueue-$s:$(tag_of "$s")"
    load workers "jobqueue-$s:$old" "jobqueue-$s:$(tag_of "$s")" >/dev/null 2>&1
    old_tags+=(--set-string "image.tags.$s=$old")
    new_tags+=(--set-string "image.tags.$s=$(tag_of "$s")")
  done
  deploy "$release_dir/deploy/chart/jobqueue" "${old_tags[@]}"
  # Undo newer migrations too, so that the upgrade has to run them under load.
  for file in $(ls -r migrations/*.sql); do
    [[ ! -e "$release_dir/$file" ]] || continue
    { sed '1,/^-- +goose Down/d' "$file"
      echo "DELETE FROM goose_db_version WHERE version_id = $((10#$(basename "$file" | cut -d_ -f1)));"; } | sql
  done
  schema="$(schema)"
  started=$SECONDS
  before="$(pods)"
  start_check load -n 3000 -over 100s -wait 6m -graceful
  for _ in $(seq 1 60); do (($(jobs_in running) == 0)) || break; sleep 1; done

  say "upgrading to this version"
  deploy "$CHART" "${new_tags[@]}"
  echo "upgraded after $((SECONDS - started)) s; schema version $schema to $(schema)"
  [[ "$(schema)" == "$((10#$(ls migrations/*.sql | tail -1 | xargs basename | cut -d_ -f1)))" ]] || die "the migrations did not run"
  say "draining $CLUSTER-worker"
  kc drain "$CLUSTER-worker" --ignore-daemonsets --delete-emptydir-data --timeout=180s | grep evicted
  echo "drained after $((SECONDS - started)) s"

  after="$(pods)"
  stayed="$(comm -12 <(echo "$before") <(echo "$after") | grep -c . || true)"
  [[ "$stayed" == 0 ]] || die "$stayed old pods are still running"
  [[ -z "$(check_state)" ]] || die "the load ended before the drain did, so this run proves nothing"
  finish_check
  echo "PASS: upgraded from $old and drained a node while jobs arrived"
}

case "${1:-}" in
  scale | alert | upgrade) "$1" ;;
  *) die "usage: scripts/k8s-check.sh scale|alert|upgrade" ;;
esac
