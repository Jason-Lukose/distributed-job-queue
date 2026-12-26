#!/usr/bin/env bash
# Floods the queue as one tenant while another submits a few jobs, then puts
# low jobs behind many high ones. Uses its own containers and data, which are
# removed afterwards.
set -euo pipefail
cd "$(dirname "$0")/.."

export COMPOSE_PROJECT_NAME=jobqueue-fair
export API_PORT="" WEB_PORT="" # any free ports
# Half of what the four workers can run at once, so that the limit matters.
export TENANT_MAX_RUNNING=16

compose() { docker compose --progress quiet "$@"; }
trap 'compose --profile tools down --volumes --timeout 1 >/dev/null 2>&1' EXIT

compose up --detach >/dev/null 2>&1 || { echo "FAIL: the system did not start"; exit 1; }
compose run --rm --no-deps -T check fair -max-running "$TENANT_MAX_RUNNING"
