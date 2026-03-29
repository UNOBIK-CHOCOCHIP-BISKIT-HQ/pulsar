# Apache Pulsar End-to-End in Python

This repository provides a practical, runnable Apache Pulsar implementation in Python:

- Pulsar bootstrap/admin setup (`tenant`, `namespace`, partitioned topic)
- Producer and consumer CLI flows
- Typed schema demo (`OrderEvent`) with Pulsar JSON schema
- Capstone subsystems: adaptive partitioner, flight recorder/replay, schema risk scanner, SLO guardrail
- Local Pulsar runtime with Docker Compose
- Beginner-to-pro documentation, including a deep LaTeX guide
- CLI demo script and sample interaction transcripts

## Quick Start

1. Start Pulsar standalone:

```bash
make up
```

2. Install Python package:

```bash
make install
```

3. Bootstrap tenant/namespace/topic:

```bash
make bootstrap
```

4. Produce and consume messages:

```bash
make produce
make consume
```

5. Run the interactive full demo:

```bash
make demo
```

For non-interactive mode:

```bash
make demo-auto
```

## Capstone Commands

```bash
# Signature subsystem demo
pulsar-lab capstone-produce \
  --topic persistent://acme/retail/orders \
  --count 30 \
  --key-space 2 \
  --adaptive-min-messages 8 \
  --adaptive-hot-threshold 0.15 \
  --snapshot-file configs/slo_snapshots.json \
  --record-file artifacts/flight/session.jsonl

# Replay recorded control/data timeline
pulsar-lab flight-replay --record-file artifacts/flight/session.jsonl --speed 10

# Scan schema blast radius
pulsar-lab schema-risk-scan \
  --old-schema schemas/order_event_v1.json \
  --new-schema schemas/order_event_v2.json \
  --registry configs/downstream_registry.json
```

## Capstone Deliverables

```bash
make capstone-experiments
make reproduce-paper
make fault-matrix
make incident-replay
```

## CLI Entry Point

Use `pulsar-lab --help` to see all commands.

## Docs

See the [`docs/`](docs) directory for:

- Getting started guide
- CLI demos and transcripts
- Architecture/flow explanation
- `pulsar_beginners_to_pro.tex` (beginner-to-advanced deep learning guide)
