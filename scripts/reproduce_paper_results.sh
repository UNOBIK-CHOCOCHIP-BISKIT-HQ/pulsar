#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

bash scripts/run_experiments.sh

cp artifacts/results/benchmark_summary.md docs/benchmark_summary_snapshot.md
cp artifacts/results/schema_risk_report.md docs/schema_risk_snapshot.md

echo "Paper artifacts refreshed:"
echo "- docs/benchmark_summary_snapshot.md"
echo "- docs/schema_risk_snapshot.md"
