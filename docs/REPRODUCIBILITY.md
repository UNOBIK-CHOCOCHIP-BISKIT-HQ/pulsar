# Reproducibility Guide

## Full reproducible run

```bash
bash scripts/reproduce_paper_results.sh
```

## What this does

1. Runs the benchmark harness.
2. Runs schema risk scan.
3. Runs SLO guardrail evaluation.
4. Runs live flight recording/replay when Pulsar endpoint is reachable.
5. Copies key markdown snapshots into `docs/`.

## Recommended artifact checks

```bash
ls -1 artifacts/results
cat docs/benchmark_summary_snapshot.md
cat docs/schema_risk_snapshot.md
```
