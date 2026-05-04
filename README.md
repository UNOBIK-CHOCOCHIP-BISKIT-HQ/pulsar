# Apache Pulsar End-to-End in Python 

This repository provides a practical, runnable Apache Pulsar implementation in Python:

- Pulsar bootstrap/admin setup (`tenant`, `namespace`, partitioned topic)
- Producer and consumer CLI flows
- Typed schema demo (`OrderEvent`) with Pulsar JSON schema
- Capstone subsystems: adaptive partitioner, flight recorder/replay, schema risk scanner, SLO guardrail
- Local Pulsar runtime with Docker Compose
- Beginner-to-pro documentation, including a deep LaTeX guide
- CLI demo script and sample interaction transcripts
- **Rich terminal UI** — coloured tables, progress bars, and live dashboards

## Quick Start (Primary Demo Path)

1. Start Pulsar standalone:

```bash
make up
```

2. Install Python package:

```bash
make install
```

3. Check your environment:

```bash
make doctor
```

4. Launch the official web showcase entrypoint:

```bash
make showcase
```

Then open:

```bash
http://127.0.0.1:8765
```

The showcase runs the full mandatory capstone storyline:

- health/preflight
- bootstrap
- capstone produce
- flight replay
- schema risk scan
- SLO guardrail evaluation
- final summary with artifacts

## CLI/TUI (Secondary / Advanced)

You can still run terminal-first flows:

```bash
make demo
```

For non-interactive mode:

```bash
make demo-auto
```

TA-ready full showcase (all major commands + capstone flow):

```bash
bash scripts/ta_showcase_demo.sh
```

See [`docs/TA_SHOWCASE_RUNBOOK.md`](docs/TA_SHOWCASE_RUNBOOK.md) for the narrated manual walkthrough.

## Configuration Precedence

Command defaults are resolved in this order:

1. Explicit CLI flag (`--service-url`, `--admin-url`, etc.)
2. Environment variables (`PULSAR_SERVICE_URL`, `PULSAR_ADMIN_URL`, `PULSAR_CLUSTER`)
3. Config file (`configs/settings.json` or `~/.pulsar-lab/settings.json`)
4. Built-in defaults

## Output Modes

By default `pulsar-lab` detects whether stdout is a terminal:

| Situation | Default output |
|---|---|
| Interactive terminal | `--output pretty` — rich tables, colours, progress bars |
| Pipe / CI | `--output json` — machine-readable JSON (backward compatible) |
| Suppress output | `--output quiet` — exit code only |

Override explicitly:

```bash
pulsar-lab --output json schema-risk-scan ...   # always JSON
pulsar-lab --output pretty consume ...          # force rich output
```

## CLI Commands

| Command | Description |
|---|---|
| `bootstrap` | Create tenant/namespace/partitioned topic |
| `produce` | Produce JSON messages |
| `produce-orders` | Produce typed `OrderEvent` messages |
| `consume` | Consume JSON messages |
| `consume-orders` | Consume typed `OrderEvent` messages |
| `consume-dlt` | Consume with Dead Letter Topic |
| `consume-multi` | Consume from multiple topics |
| `read` | Reader API (no subscription) |
| `verify-ordering` | Verify monotonic ordering per partition (sequence field) |
| `fan-out-demo` | Fan-out pub-sub demo (unique subscriptions) |
| `durable-subscription-demo` | Durable subscription resume demo |
| `load-balance-demo` | Competing-consumer load distribution demo (shared subscription) |
| `persistence-demo` | Produce → restart broker → consume (persistence check) |
| `fault-tolerance-demo` | Durable subscription resume across broker restart |
| `broker-takeover-demo` | Stop a broker in a multi-broker cluster; verify ownership takeover + durable resume |
| `cluster-rebalance-demo` | Coordinator-driven partition ownership rebalance when brokers leave/join (multi-broker) |
| `retention-compaction-demo` | Retention policy + topic compaction trigger with internal stats inspection |
| `retention-get` | Get namespace retention policy |
| `retention-set` | Set namespace retention policy |
| `capstone-produce` | Adaptive partitioner + SLO guardrail + flight recording |
| `flight-replay` | Replay flight recorder JSONL (`--interactive` for step mode) |
| `schema-risk-scan` | Schema blast radius analysis |
| `slo-guardrail-eval` | Evaluate SLO guardrail decisions |
| `hot-key-watch` | Live hot-key dashboard |
| `status` | Broker health, clusters, tenants |
| `doctor` | Environment diagnostics |
| `init` | Interactive setup wizard |
| `config show/set/reset` | Manage local config file |
| `completion` | Generate shell completion script |

Tip: every command supports `--example` to print a copy-pasteable usage example:

```bash
pulsar-lab capstone-produce --example
pulsar-lab schema-risk-scan --example
```

## Shell Completion

```bash
# bash
eval $(pulsar-lab completion bash)

# zsh
pulsar-lab completion zsh > ~/.zsh/completions/_pulsar-lab

# fish
pulsar-lab completion fish > ~/.config/fish/completions/pulsar-lab.fish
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

# Live hot-key dashboard (run in a second terminal while produce runs)
make watch

# Interactive event replay
pulsar-lab flight-replay --record-file artifacts/flight/session.jsonl --interactive

# Replay at 10× speed
pulsar-lab flight-replay --record-file artifacts/flight/session.jsonl --speed 10

# Scan schema blast radius
pulsar-lab schema-risk-scan \
  --old-schema schemas/order_event_v1.json \
  --new-schema schemas/order_event_v2.json \
  --registry configs/downstream_registry.json
```

## Capstone Deliverables (CLI)

```bash
make capstone-experiments
make reproduce-paper
make fault-matrix
make incident-replay
```

## CLI Entry Point

Use `pulsar-lab --help` to see all commands.  
See [`docs/cli-reference.md`](docs/cli-reference.md) for the full auto-generated reference.

## Docs

See the [`docs/`](docs) directory for:

- **[Project Journey: Naive to Complex](docs/PROJECT_JOURNEY.md)** — The story of how this project evolved
- Getting started guide
- CLI demos and transcripts
- Architecture/flow explanation
- Presentation/viva guide (`docs/PRESENTATION_GUIDE.md`)
- [`cli-reference.md`](docs/cli-reference.md) — auto-generated CLI reference (`make docs` to regenerate)
- `pulsar_beginners_to_pro.tex` (beginner-to-advanced deep learning guide)
