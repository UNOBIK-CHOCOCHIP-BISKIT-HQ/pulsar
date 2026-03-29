#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

export PYTHONPATH="$ROOT_DIR/src"

if ! curl -fsS "http://localhost:8080/admin/v2/clusters" >/dev/null 2>&1; then
  echo "Pulsar admin endpoint is not reachable. Start stack first (make up)."
  exit 1
fi

mkdir -p artifacts/flight artifacts/results

python -m pulsar_lab.cli capstone-produce \
  --topic persistent://acme/retail/orders \
  --count 30 \
  --key-space 2 \
  --adaptive-min-messages 8 \
  --adaptive-hot-threshold 0.15 \
  --interval-ms 5 \
  --snapshot-file configs/slo_snapshots.json \
  --record-file artifacts/flight/incident_demo.jsonl > artifacts/results/incident_demo_produce.json

python -m pulsar_lab.cli flight-replay \
  --record-file artifacts/flight/incident_demo.jsonl \
  --speed 15 \
  --max-events 40 > artifacts/results/incident_demo_replay.json

echo "Incident replay demo artifacts:"
echo "- artifacts/flight/incident_demo.jsonl"
echo "- artifacts/results/incident_demo_produce.json"
echo "- artifacts/results/incident_demo_replay.json"
