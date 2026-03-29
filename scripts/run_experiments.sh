#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

export PYTHONPATH="$ROOT_DIR/src"

mkdir -p artifacts/results artifacts/flight

echo "[1/5] Running reproducible benchmark harness..."
python benchmarks/run_experiments.py --profiles benchmarks/profiles.json --output-dir artifacts/results

echo "[2/5] Running schema risk scanner..."
python -m pulsar_lab.cli schema-risk-scan \
  --old-schema schemas/order_event_v1.json \
  --new-schema schemas/order_event_v2.json \
  --registry configs/downstream_registry.json \
  --output-json artifacts/results/schema_risk_report.json \
  --output-markdown artifacts/results/schema_risk_report.md

echo "[3/5] Evaluating SLO guardrail decisions..."
python -m pulsar_lab.cli slo-guardrail-eval \
  --snapshot-file configs/slo_snapshots.json \
  --max-p99-latency-ms 200 \
  --max-backlog 1000 \
  --max-error-rate 0.05 > artifacts/results/slo_guardrail_eval.json

if curl -fsS "http://localhost:8080/admin/v2/clusters" >/dev/null 2>&1; then
  echo "[4/5] Pulsar detected. Running incident flight recording demo..."
  python -m pulsar_lab.cli capstone-produce \
    --topic persistent://acme/retail/orders \
    --count 25 \
    --key-space 2 \
    --adaptive-min-messages 8 \
    --adaptive-hot-threshold 0.15 \
    --interval-ms 10 \
    --snapshot-file configs/slo_snapshots.json \
    --record-file artifacts/flight/capstone_session.jsonl > artifacts/results/capstone_produce.json

  python -m pulsar_lab.cli flight-replay \
    --record-file artifacts/flight/capstone_session.jsonl \
    --speed 10 \
    --max-events 30 > artifacts/results/flight_replay_sample.json
else
  echo "[4/5] Pulsar not running. Skipping live capstone produce/replay run."
fi

echo "[5/5] Writing experiment index..."
cat > artifacts/results/EXPERIMENT_INDEX.md <<'INDEX'
# Experiment Outputs

- `benchmark_samples.csv`: raw run data for all methods.
- `benchmark_summary.csv`: aggregate metrics.
- `benchmark_summary.md`: markdown table used in paper/report.
- `benchmark_p99_latency.svg`: p99 latency chart.
- `benchmark_mean_throughput.svg`: throughput chart.
- `schema_risk_report.json`: scanner machine-readable output.
- `schema_risk_report.md`: human-readable blast radius report.
- `slo_guardrail_eval.json`: guardrail decision timeline.
- `capstone_produce.json`: live run stats (if Pulsar available).
- `flight_replay_sample.json`: replay sample (if Pulsar available).
INDEX

echo "Done. See artifacts/results/EXPERIMENT_INDEX.md"
