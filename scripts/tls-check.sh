#!/usr/bin/env bash
# Starts its own copy of the system and proves that it refuses unencrypted and
# unknown callers, and that no secret reaches its logs. Every refusal is paired
# with the same call done properly, so that a broken system cannot pass. The
# copy and its data are removed afterwards.
set -euo pipefail
cd "$(dirname "$0")/.."

export COMPOSE_PROJECT_NAME=jobqueue-tls
export API_PORT="" WEB_PORT="" # any free ports
# A password that cannot appear by chance, so that finding it means a leak.
POSTGRES_PASSWORD="tls-check-$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')"
export POSTGRES_PASSWORD

compose() { docker compose --progress quiet "$@"; }
tmp="$(mktemp -d)"
cleanup() {
  compose --profile tools down --volumes --timeout 1 >/dev/null 2>&1 || true
  rm -rf "$tmp"
}
trap cleanup EXIT
die() { echo "FAIL: $*"; exit 1; }
ok() { echo "ok    $*"; }

# refused <what> <reason, as a pattern> <command...>
refused() {
  local what="$1" reason="$2" out
  shift 2
  if out="$("$@" 2>&1)"; then die "$what was accepted"; fi
  grep -qE "$reason" <<<"$out" || die "$what failed, but not for the expected reason: $out"
  ok "$what is refused"
}

compose up --detach >"$tmp/up" 2>&1 || { cat "$tmp/up"; die "the system did not start"; }
# A second CA that nothing here trusts.
compose run --rm --no-deps -T certs /certs/other >/dev/null

# Throwaway containers reach the servers over the network, and see all the files.
all_certs="${COMPOSE_PROJECT_NAME}_certs:/all:ro"

echo "PostgreSQL"
pg() { # <connection settings>
  # shellcheck disable=SC2016 # expanded inside the container
  compose run --rm --no-deps -T -v "$all_certs" --entrypoint sh postgres -c \
    'PGPASSWORD="$POSTGRES_PASSWORD" exec psql "host=postgres user=jobqueue dbname=jobqueue connect_timeout=30 $1" \
       -Atc "SELECT version FROM pg_stat_ssl WHERE pid = pg_backend_pid()"' sh "$1"
}
trusted="sslmode=verify-full sslrootcert=/all/client/ca.crt"
version="$(pg "$trusted")" || die "the right client could not connect"
[[ "$version" == TLSv1.3 ]] || die "the connection used '$version', not TLSv1.3"
ok "a client that trusts our CA connects with TLSv1.3"
refused "an unencrypted connection" 'no pg_hba.conf entry.*no encryption' pg "sslmode=disable"
refused "a server that the client's CA did not sign" 'certificate verify failed' \
  pg "sslmode=verify-full sslrootcert=/all/other/client/ca.crt"
refused "TLS 1.2" 'protocol version' pg "$trusted ssl_max_protocol_version=TLSv1.2"

echo "Kafka"
# Four clients at once in one container, because each is slow to start. Each
# leaves its output and exit status behind.
# shellcheck disable=SC2016 # expanded inside the container
# The clients need little memory; without this each takes as much as the broker.
compose run --rm --no-deps -T --user 0 -e KAFKA_HEAP_OPTS='-Xms16m -Xmx96m' \
  -v "$all_certs" -v "$tmp:/out" --entrypoint bash kafka -c '
  trust() { printf "security.protocol=SSL\nssl.truststore.type=PEM\nssl.truststore.location=%s\n" "$1"; }
  cert() { printf "ssl.keystore.type=PEM\nssl.keystore.location=/all/client/tls-combined.pem\n"; }
  { trust /all/client/ca.crt; cert; } >/tmp/good
  : >/tmp/plain
  trust /all/client/ca.crt >/tmp/nocert
  { trust /all/other/client/ca.crt; cert; } >/tmp/wrongca
  for client in good plain nocert wrongca; do
    # A busy machine must not fail the check, so the limits are long. A refused
    # certificate is reported at once; only without TLS is there nothing to do
    # but wait.
    limit=30000
    [[ "$client" != plain ]] || limit=8000
    printf "request.timeout.ms=%s\ndefault.api.timeout.ms=%s\n" "$limit" "$limit" >>"/tmp/$client"
    { /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --command-config "/tmp/$client" --list >"/out/$client" 2>&1
      echo $? >"/out/$client.code"; } &
  done
  wait
  nc -z -w 2 kafka 9092; echo $? >/out/port-9092
  nc -z -w 2 kafka 9093; echo $? >/out/port-9093
' || die "the Kafka clients did not run"
kafka() { cat "$tmp/$1"; return "$(cat "$tmp/$1.code")"; }
topics="$(kafka good)" || die "the right client could not connect: $topics"
grep -q '^jobs\.ready' <<<"$topics" || die "the right client saw no topic: $topics"
ok "a client with a certificate from our CA lists the topics"
refused "a client without TLS" 'TimeoutException|disconnected' kafka plain
refused "a client without a certificate" 'SslAuthenticationException|SSL handshake failed|bad_certificate|certificate_required' kafka nocert
refused "a broker that the client's CA did not sign" 'SslAuthenticationException|SSL handshake failed' kafka wrongca
[[ "$(cat "$tmp/port-9092")" == 0 && "$(cat "$tmp/port-9093")" != 0 ]] ||
  die "the unencrypted controller port must be closed to other containers"
ok "the unencrypted controller port is closed to other containers"

echo "API"
compose run --rm --no-deps -T -v "$all_certs" --entrypoint cat postgres /all/client/ca.crt >"$tmp/ca.crt"
compose run --rm --no-deps -T -v "$all_certs" --entrypoint cat postgres /all/other/client/ca.crt >"$tmp/other.crt"
make_key() { compose run --rm --no-deps -T keys create "$1" 2>/dev/null; }
key="$(make_key tls-check)" || die "could not make a key"
api="$(compose port api 50052)"
[[ "$api" == 127.0.0.1:* ]] || die "the API is published on $api, not only on this machine"
printf '\0\0\0\0\0' >"$tmp/empty" # an empty gRPC message
# list_jobs <key or nothing> <scheme> <CA file> prints the gRPC status. The key
# goes to curl on its input, so that it is not among the arguments.
list_jobs() {
  local how=(--http2 --cacert "$3")
  [[ "$2" == https ]] || how=(--http2-prior-knowledge)
  { [[ -z "$1" ]] || printf 'header = "authorization: Bearer %s"\n' "$1"; } |
    curl -sS -K - --noproxy '*' --max-time 30 "${how[@]}" -H 'content-type: application/grpc' -H 'te: trailers' \
      --data-binary "@$tmp/empty" -D "$tmp/headers" -o /dev/null \
      "$2://$api/jobqueue.v1.JobQueueService/ListJobs" || return
  tr -d '\r' <"$tmp/headers" | awk -F ': ' '$1 == "grpc-status" { print $2 }'
}
[[ "$(list_jobs "$key" https "$tmp/ca.crt")" == 0 ]] || die "a call with a good key failed"
ok "a call over TLS with a key succeeds"
refused "a call without TLS" 'curl: \([0-9]+\)' list_jobs "$key" http "$tmp/ca.crt"
refused "an API certificate that the client's CA did not sign" 'curl: \(60\)' list_jobs "$key" https "$tmp/other.crt"
# 16 is UNAUTHENTICATED.
[[ "$(list_jobs "" https "$tmp/ca.crt")" == 16 ]] || die "a call without a key was not refused"
ok "a call without a key is refused"
[[ "$(list_jobs "jq_$(printf 'x%.0s' {1..43})" https "$tmp/ca.crt")" == 16 ]] || die "a wrong key was not refused"
ok "a call with a wrong key is refused"

echo "Status page"
compose run --rm --no-deps -T check load -n 9 -tenant tls-check >"$tmp/load" 2>&1 || { cat "$tmp/load"; die "jobs did not run"; }
web="$(compose port web 8081)"
[[ "$web" == 127.0.0.1:* ]] || die "the page is published on $web, not only on this machine"
page() { curl -sS --noproxy '*' --max-time 30 "$@"; }
got="$(page -o /dev/null -w '%{http_code} %{redirect_url}' "http://$web/")"
[[ "$got" == "303 http://$web/login" ]] || die "a visitor without a key got: $got"
ok "a visitor without a key is sent to sign in"
sign_in() { # <key>
  printf 'data-urlencode = "key=%s"\n' "$1" |
    page -K - -c "$tmp/cookies" -o /dev/null -w '%{http_code}' "http://$web/login"
}
[[ "$(sign_in "jq_wrong")" == 401 ]] || die "the page accepted a wrong key"
ok "the page refuses a wrong key"
[[ "$(sign_in "$key")" == 303 ]] || die "the page refused a good key"
page -b "$tmp/cookies" "http://$web/" | grep -q 'href="/jobs/' || die "the signed-in page lists no job"
ok "with a good key the page lists that tenant's jobs"

echo "Logs"
secrets="$POSTGRES_PASSWORD|jq_[A-Za-z0-9_-]{43}|PRIVATE KEY"
# The search must be able to find each kind of secret.
for sample in "$POSTGRES_PASSWORD" "$key" "-----BEGIN PRIVATE KEY-----"; do
  grep -qE -e "$secrets" <<<"log line with $sample in it" || die "the search would miss a secret"
done
compose logs --no-color >"$tmp/logs" 2>&1
grep -q '"msg":"listening"' "$tmp/logs" || die "the logs are missing, so searching them proves nothing"
found="$(grep -E -e "$secrets" "$tmp/logs" | awk '{ print $1 }' | sort | uniq -c || true)"
[[ -z "$found" ]] || die "secrets in the logs of: $found"
ok "no password, API key, or private key in $(wc -l <"$tmp/logs" | tr -d ' ') lines of logs"

echo "PASS"
