#!/usr/bin/env bash
# Runs the system on a local kind cluster. Everything is local and free.
#
# Usage: scripts/k8s.sh up|smoke|key <tenant>|open|down|lint
#   up     create the cluster if needed, then install or upgrade everything
#   smoke  run one job of each type from inside the cluster
#   key    make an API key for a tenant and print it
#   open   show the status page, Grafana, Prometheus, Alertmanager, and Jaeger
#   down   delete the cluster and its data
#   lint   check the chart and manifests (no cluster or Docker needed)
# CLUSTER names the cluster (default "jobqueue").
# MINIMAL=1 leaves out autoscaling, monitoring, and tracing.
#
# scripts/k8s-check.sh loads this file for its functions.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

CLUSTER="${CLUSTER:-jobqueue}"
NS=jobqueue
CHART=deploy/chart/jobqueue
SERVICES="api publisher scheduler worker migrate web testserver check keys"
THIRD_PARTY="postgres:18.7-alpine apache/kafka:4.4.0"
KEDA_VERSION=2.21.2
MONITORING_VERSION=96.9.5
CERT_MANAGER_VERSION=v1.22.0
# Our own file, so the user's ~/.kube/config and its current context are never touched.
export KUBECONFIG="$PWD/.kube/jobqueue"

# The context is always named: another cluster may share the file.
kc() { kubectl --context "kind-$CLUSTER" -n "$NS" "$@"; }
# Everything it downloads is public. Docker's login helper is not needed for that
# and can hang, so Helm gets an empty Docker configuration.
helm_() { DOCKER_CONFIG="$PWD/.kube/no-docker-login" bin/helm --kube-context "kind-$CLUSTER" -n "$NS" "$@"; }
say() { echo "== $*"; }
die() { echo "FAIL: $*" >&2; exit 1; }
exists() { bin/kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; }

diagnose() {
  set +e
  echo "---- pods"; kc get pods -o wide
  echo "---- recent events"; kc get events --sort-by=.lastTimestamp | tail -30
  # Only pods that are not healthy, or have restarted.
  for pod in $(kc get pods --no-headers | awk '{split($2, r, "/")} $3 != "Completed" && (r[1] != r[2] || $4 > 0) {print $1}'); do
    echo "---- logs of $pod"; kc logs "$pod" --tail=30
    echo "---- earlier logs of $pod"; kc logs "$pod" --tail=15 --previous 2>/dev/null
  done
}

# A tag made from what is in the image. A rebuilt image gets a new one, which
# changes the pod spec and so replaces the pods; an unchanged one changes
# nothing. A fixed tag like :local would leave the old pods running.
tag_of() {
  docker image inspect --format '{{json .RootFS.Layers}}{{json .Config}}' "jobqueue-$1:local" |
    shasum -a 256 | cut -c1-12
}

load() { # <node role: workers|control-plane> <image>...
  local nodes
  if [[ "$1" == workers ]]; then nodes="$CLUSTER-worker,$CLUSTER-worker2"; else nodes="$CLUSTER-control-plane"; fi
  shift
  bin/kind load docker-image --name "$CLUSTER" --nodes "$nodes" "$@"
}

# Docker pulls the images and keeps them, so that a new cluster does not download
# everything again.
pull() { # <image>...
  local image pids=()
  for image in "$@"; do
    docker image inspect "$image" >/dev/null 2>&1 || { docker pull --quiet "$image" & pids+=($!); }
  done
  for image in ${pids[@]+"${pids[@]}"}; do wait "$image"; done
}

# Pulled images carry several platforms in their index but only one on disk, which
# `kind load docker-image` cannot import from Docker's containerd image store.
# So save just the node's platform. Skipped when the node already has it: these
# are large and their tags name one version.
load_pulled() { # <image>...
  local node="$CLUSTER-control-plane" arch image missing=()
  arch="$(docker version --format '{{.Server.Arch}}')"
  for image in "$@"; do
    docker exec "$node" crictl inspecti -q "$image" >/dev/null 2>&1 || missing+=("$image")
  done
  [[ ${#missing[@]} -gt 0 ]] || return 0
  docker save --platform "linux/$arch" -o "$tmp/images.tar" "${missing[@]}"
  bin/kind load image-archive --name "$CLUSTER" --nodes "$node" "$tmp/images.tar"
  rm "$tmp/images.tar"
}

# Runs SQL from stdin, so that no password appears in a command line.
sql() { kc exec -i statefulset/postgres -- psql -qAt -v ON_ERROR_STOP=1 -U jobqueue "$@"; }

secret() { # <namespace> <name> [more kubectl arguments]: made once, random
  local ns="$1" name="$2"; shift 2
  kc -n "$ns" get secret "$name" >/dev/null 2>&1 ||
    openssl rand -hex 24 | tr -d '\n' | kc -n "$ns" create secret generic "$name" --from-file=password=/dev/stdin "$@"
}

# KEDA's login. The chart's migration gives it the one right it needs.
scaler_login() {
  local password
  password="$(kc get secret jobqueue-scaler -o jsonpath='{.data.password}' | base64 --decode)"
  sql <<SQL
DO \$\$ BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'jobqueue_scaler') THEN CREATE ROLE jobqueue_scaler; END IF;
  ALTER ROLE jobqueue_scaler LOGIN PASSWORD '$password';
END \$\$;
SQL
}

CERT_MANAGER=(oci://quay.io/jetstack/charts/cert-manager
  --version "$CERT_MANAGER_VERSION" -f deploy/local/cert-manager.yaml)
KEDA=(keda --repo https://kedacore.github.io/charts --version "$KEDA_VERSION" -f deploy/local/keda.yaml)
MONITORING=(oci://ghcr.io/prometheus-community/charts/kube-prometheus-stack
  --version "$MONITORING_VERSION" -f deploy/local/monitoring.yaml)

# Loads every image that the manifests on stdin name.
load_images_of() {
  local images
  images="$(grep -oE '(image: |--prometheus-config-reloader=)"?[^" ]+' | sed -E 's/^[^=]*(: |=)"?//' | sort -u)"
  # shellcheck disable=SC2086 # split into words on purpose
  pull $images
  # shellcheck disable=SC2086
  load_pulled $images
}

# The chart needs certificates, so this is installed even with MINIMAL=1.
certificates() {
  say "installing cert-manager and making the local certificates"
  # The node pulls these small images itself: Docker cannot export their
  # platform for `kind load`.
  helm_ upgrade --install cert-manager "${CERT_MANAGER[@]}" -n cert-manager --create-namespace \
    --wait=watcher --timeout 4m >"$tmp/cert-manager.log" 2>&1 ||
    { cat "$tmp/cert-manager.log"; die "cert-manager did not install"; }
  kc apply -f deploy/local/certs.yaml
  kc wait --for=condition=Ready certificate --all --timeout=120s
}

# The local PostgreSQL and Kafka, and who may connect to them.
infrastructure() {
  kc apply -f deploy/local/postgres.yaml -f deploy/local/kafka.yaml -f deploy/local/netpol.yaml
  wait_for_infrastructure
}
wait_for_infrastructure() {
  kc rollout status statefulset/postgres --timeout=300s
  kc rollout status deployment/kafka --timeout=300s
}

addons() {
  say "installing KEDA, Prometheus, Grafana, and Jaeger"
  kc get namespace monitoring >/dev/null 2>&1 || kc create namespace monitoring
  secret monitoring grafana-admin --from-literal=user=admin
  secret "$NS" jobqueue-scaler
  scaler_login
  # KEDA checks PostgreSQL's certificate against this copy of the CA.
  kc get namespace keda >/dev/null 2>&1 || kc create namespace keda
  kc get secret jobqueue-client-tls -o jsonpath='{.data.ca\.crt}' | base64 --decode |
    kc -n keda create configmap jobqueue-ca --from-file=ca.crt=/dev/stdin --dry-run=client -o yaml |
    kc -n keda apply -f -
  { helm_ template keda "${KEDA[@]}"; helm_ template monitoring "${MONITORING[@]}"; cat deploy/local/jaeger.yaml; } |
    load_images_of
  kc apply -f deploy/local/jaeger.yaml
  local keda=0 monitoring=0
  helm_ upgrade --install keda "${KEDA[@]}" -n keda \
    --wait=watcher --timeout 4m >"$tmp/keda.log" 2>&1 &
  local keda_pid=$!
  helm_ upgrade --install monitoring "${MONITORING[@]}" -n monitoring \
    --wait=watcher --timeout 4m >"$tmp/monitoring.log" 2>&1 || monitoring=$?
  wait "$keda_pid" || keda=$?
  [[ $keda == 0 ]] || { cat "$tmp/keda.log"; die "KEDA did not install"; }
  [[ $monitoring == 0 ]] || { cat "$tmp/monitoring.log"; die "monitoring did not install"; }
  kc rollout status deployment/jaeger --timeout=300s
}

# Chart settings for a cluster that has no KEDA, Prometheus, or Jaeger.
WITHOUT_ADDONS=(--set worker.autoscaling.enabled=false --set otel.endpoint= --set metrics.monitor.enabled=false
  --set metrics.alerts.enabled=false --set metrics.dashboard.enabled=false)

up() {
  for s in $SERVICES; do
    docker image inspect "jobqueue-$s:local" >/dev/null 2>&1 || {
      say "building images"
      docker compose --profile tools build
      break
    }
  done
  # Images that compose.yaml does not describe are built from the Dockerfile.
  local s described
  described="$(docker compose --profile tools config --services)"
  for s in $SERVICES; do
    grep -qx "$s" <<<"$described" || docker build --quiet --target "$s" -t "jobqueue-$s:local" . >/dev/null
  done
  # shellcheck disable=SC2086 # split into words on purpose
  pull $THIRD_PARTY

  mkdir -p .kube
  if exists; then
    bin/kind export kubeconfig --name "$CLUSTER" --kubeconfig "$KUBECONFIG"
  else
    say "creating cluster $CLUSTER"
    bin/kind create cluster --name "$CLUSTER" --config deploy/kind.yaml --kubeconfig "$KUBECONFIG"
  fi
  tmp="$(mktemp -d)"
  trap 'code=$?; rm -rf "$tmp"; [[ $code == 0 ]] || diagnose; exit $code' EXIT
  kc wait --for=condition=Ready node --all --timeout=180s

  say "loading images"
  local tag tags=()
  for s in $SERVICES; do
    tag="$(tag_of "$s")"
    docker tag "jobqueue-$s:local" "jobqueue-$s:$tag"
    case "$s" in
      testserver | check | keys) load control-plane "jobqueue-$s:$tag" ;;
      *) load workers "jobqueue-$s:$tag" ;;
    esac
    tags+=(--set-string "image.tags.$s=$tag")
  done
  # shellcheck disable=SC2086 # two words on purpose
  load_pulled $THIRD_PARTY

  kc get namespace "$NS" >/dev/null 2>&1 || kc create namespace "$NS"
  certificates

  say "installing PostgreSQL, Kafka, and the test server"
  # Made once: PostgreSQL takes its password only when it first creates its data.
  # Local only, random, and passed through a pipe so it is never on disk or in argv.
  secret "$NS" jobqueue-db
  infrastructure
  sed "s|jobqueue-testserver:local|jobqueue-testserver:$(tag_of testserver)|" deploy/local/testserver.yaml |
    kc apply -f -
  kc rollout status deployment/testserver --timeout=120s

  if [[ -n "${MINIMAL:-}" ]]; then
    tags+=("${WITHOUT_ADDONS[@]}")
  else
    addons
  fi

  say "installing the chart"
  # K8S_HELM_ARGS adds settings, for example: --set web.enabled=false
  # shellcheck disable=SC2086 # split into words on purpose
  helm_ upgrade --install jobqueue "$CHART" -f deploy/local/values.yaml "${tags[@]}" \
    --wait=watcher --wait-for-jobs --timeout 5m ${K8S_HELM_ARGS:-}
  say "ready"
}

# Runs one of the programs that run once, check or keys, as a Job.
run_job() { # <manifest> <job name> <image> <arguments>...
  local manifest="$1" name="$2" image="$3" args
  shift 3
  args="$(printf '"%s",' "$@")"
  load control-plane "$image" >/dev/null 2>&1
  kc delete job "$name" --ignore-not-found --wait >/dev/null
  sed -e "s|image: jobqueue-$name:local|image: $image|" -e "s|args: \[[a-z]*\]|args: [${args%,}]|" \
    -e "s|activeDeadlineSeconds: 420|activeDeadlineSeconds: 900|" "$manifest" | kc apply -f - >/dev/null
}

# Prints the tag under which the image built here was given to the cluster. It
# may have been rebuilt since the cluster was last updated.
current() { # <service>
  local tag
  tag="$(tag_of "$1")"
  docker tag "jobqueue-$1:local" "jobqueue-$1:$tag"
  echo "jobqueue-$1:$tag"
}

start_check() { # <arguments of cmd/check>...
  exists || die "no cluster named $CLUSTER: run make k8s-up"
  run_job deploy/local/check.yaml check "$(current check)" "$@"
}

# `kubectl wait` watches for one condition only, and a Job can end two ways.
job_state() { kc get job "$1" -o jsonpath='{.status.conditions[?(@.status=="True")].type}'; }
check_state() { job_state check; }

wait_for_job() { # <job name>: prints Complete or Failed, or what there is after 900 s
  local state=""
  for _ in $(seq 1 900); do
    state="$(job_state "$1")"
    [[ "$state" == *Complete* || "$state" == *Failed* ]] && break
    sleep 1
  done
  echo "$state"
}

finish_check() {
  local state
  state="$(wait_for_job check)"
  kc logs job/check || true
  [[ "$state" == *Complete* ]] || die "the check did not pass"
}

smoke() {
  trap 'code=$?; [[ $code == 0 ]] || diagnose; exit $code' EXIT
  start_check smoke
  finish_check
}

key() { # <tenant>
  [[ "${1:-}" =~ ^[A-Za-z0-9._-]{1,128}$ ]] ||
    die "name a tenant: 1 to 128 letters, digits, dots, dashes, or underscores (make k8s-key TENANT=demo)"
  exists || die "no cluster named $CLUSTER: run make k8s-up"
  run_job deploy/local/keys.yaml keys "$(current keys)" create "$1"
  local state
  state="$(wait_for_job keys)"
  # The log holds the key, so the Job does not outlive this command.
  kc logs job/keys
  kc delete job keys >/dev/null
  [[ "$state" == *Complete* ]] || die "no key was made"
}

open() {
  exists || die "no cluster named $CLUSTER: run make k8s-up"
  trap 'kill $(jobs -p) 2>/dev/null' EXIT
  if kc get service jobqueue-web >/dev/null 2>&1; then
    kc port-forward svc/jobqueue-web 8081 >/dev/null &
    echo "Status page:  http://localhost:8081 (sign in with a key from: make k8s-key TENANT=demo)"
  fi
  # Absent with MINIMAL=1.
  if kc get namespace monitoring >/dev/null 2>&1; then
    kc -n monitoring port-forward svc/monitoring-grafana 3000:80 >/dev/null &
    kc -n monitoring port-forward svc/monitoring-prometheus 9091:9090 >/dev/null &
    kc -n monitoring port-forward svc/monitoring-alertmanager 9093 >/dev/null &
    kc port-forward svc/jaeger 16686 >/dev/null &
    echo "Dashboard:    http://localhost:3000/d/jobqueue"
    echo "Prometheus:   http://localhost:9091"
    echo "Alertmanager: http://localhost:9093"
    echo "Traces:       http://localhost:16686"
  fi
  echo "Press Ctrl-C to stop."
  wait
}

down() {
  bin/kind delete cluster --name "$CLUSTER" --kubeconfig "$KUBECONFIG"
}

lint() {
  local version=1.36.4 optional=(--set worker.autoscaling.enabled=true
    --set metrics.monitor.enabled=true --set metrics.monitor.labels.release=monitoring
    --set metrics.alerts.enabled=true --set metrics.dashboard.enabled=true
    --set otel.endpoint=http://jaeger:4317 --set-string worker.env.WORKER_LEASE=60s
    --set api.insecurePort=50051 --set 'networkPolicy.webFrom[0].podSelector.matchLabels.app=x')
  conform() { bin/kubeconform -strict -summary -kubernetes-version "$version" "$@"; }
  render() { bin/helm template jobqueue "$CHART" --namespace "$NS" "$@"; }

  bin/helm lint --strict "$CHART"
  bin/helm lint --strict "$CHART" -f deploy/local/values.yaml "${optional[@]}"
  say "schemas, default values"
  render | conform
  # Custom resources have no built-in schema; the cluster checks those.
  say "schemas, every option on (custom resources skipped)"
  render -f deploy/local/values.yaml "${optional[@]}" | conform -skip PodMonitor,PrometheusRule,ScaledObject,TriggerAuthentication
  say "schemas, local manifests"
  conform deploy/local/{postgres,kafka,netpol,testserver,check,keys,jaeger}.yaml
  # All custom resources, so this only shows that the file parses.
  conform -skip Issuer,Certificate deploy/local/certs.yaml
  say "every chart pod is locked down, bounded, and probed"
  render | conform -schema-location 'deploy/policy/{{ .ResourceKind }}.json' -skip Service,PodDisruptionBudget,NetworkPolicy
}

[[ "${BASH_SOURCE[0]}" == "$0" ]] || return 0
case "${1:-}" in
  up | smoke | open | down | lint) "$1" ;;
  key) key "${2:-}" ;;
  *) die "usage: scripts/k8s.sh up|smoke|key <tenant>|open|down|lint" ;;
esac
