# Capstone Overview

This repository now includes a capstone track with four signature subsystems:

- Adaptive Key Partitioner
- Flight Recorder + Replay
- Schema Risk Scanner
- SLO Guardrail Controller

## Why this is not a tutorial repo

The capstone assets include:

- Reproducible infra profiles (`infra/terraform`, `infra/helm`)
- Fault-injection automation (`scripts/run_fault_matrix.sh`)
- Formal specification (`specs/PulsarCapstone.tla`)
- Quantitative benchmark harness (`benchmarks/run_experiments.py`)
- One-click experiments (`scripts/run_experiments.sh`)
- Reproduce-paper script (`scripts/reproduce_paper_results.sh`)
- Incident replay demo (`scripts/incident_replay_demo.sh`)
- Paper-style report + runbook + architecture docs

## Capstone CLI commands

```bash
pulsar-lab capstone-produce --help
pulsar-lab flight-replay --help
pulsar-lab schema-risk-scan --help
pulsar-lab slo-guardrail-eval --help
```
