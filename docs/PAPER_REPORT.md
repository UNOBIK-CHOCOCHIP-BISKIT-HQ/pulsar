# Paper-Style Report: Capstone Pulsar Extensions

## Abstract

We present a capstone extension to a Python Pulsar stack introducing four production-oriented control layers: adaptive key partitioning, flight recording with replay, schema blast-radius risk scoring, and SLO guardrail admission control. We provide reproducible infrastructure profiles, failure injection automation, quantitative benchmark harness outputs, and formal invariants.

## Method

- Adaptive partitioning: sliding-window hot-key detection + deterministic shard routing.
- Flight recorder: append-only event timeline with replay speed control.
- Schema scanner: structural schema diff + downstream criticality scoring.
- SLO guardrail: threshold policy for allow/throttle/reject actions.

## Experimental setup

- Profiles: static baseline, manual tuning, naive autoscaling, capstone adaptive.
- Metrics: p50/p95/p99 latency, throughput, backlog proxy, error, cost index.
- Outputs: `artifacts/results/*.csv`, markdown summary, SVG charts.

## Baseline comparison protocol

1. Run `bash scripts/run_experiments.sh`.
2. Compare `benchmark_summary.csv` rows by method.
3. Inspect p99 and throughput SVG charts.
4. Correlate with schema and guardrail outputs.

## Threats to validity

- Synthetic benchmark model is simplified and not a full queueing simulation.
- Local Docker runs do not capture all cloud network pathologies.
- Guardrail policy is threshold-based (not adaptive control theory yet).

## Reproducibility

- One-click runner: `scripts/run_experiments.sh`.
- Paper refresh script: `scripts/reproduce_paper_results.sh`.
- Fault matrix runner: `scripts/run_fault_matrix.sh`.
- Replay demo: `scripts/incident_replay_demo.sh`.
