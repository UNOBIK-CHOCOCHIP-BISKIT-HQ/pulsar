#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

export PYTHONPATH="$ROOT_DIR/src"

if ! curl -fsS "http://localhost:8080/admin/v2/clusters" >/dev/null 2>&1; then
  echo "Pulsar admin endpoint is not reachable. Start stack first (make up)."
  exit 1
fi

TENANT="${TENANT:-acme}"
NAMESPACE="${NAMESPACE:-retail}"
COUNT="${COUNT:-15}"
CONTAINER="${CONTAINER:-pulsar-standalone}"

python -m pulsar_lab.cli persistence-demo \
  --tenant "${TENANT}" \
  --namespace "${NAMESPACE}" \
  --count "${COUNT}" \
  --container "${CONTAINER}"
