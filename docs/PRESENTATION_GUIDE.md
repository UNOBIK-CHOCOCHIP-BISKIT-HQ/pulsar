# Presentation Guide (Viva / Demo)

## Goal

Present a clean end-to-end Pulsar demo that shows:

1. **Data plane works** (produce/consume/read).
2. **Control plane safeguards exist** (adaptive partitioning + SLO guardrails).
3. **Engineering rigor** (replayability, schema risk scanning, reproducibility scripts).

Target duration: **12–18 minutes**.

## Fast setup (5 minutes before)

```bash
make up
make install
pulsar-lab doctor
pulsar-lab status
```

If you want deterministic defaults for the demo:

```bash
pulsar-lab config set service_url=pulsar://localhost:6650
pulsar-lab config set admin_url=http://localhost:8080
pulsar-lab config set cluster=standalone
```

## Recommended demo path (one command)

Run the full TA-ready showcase script:

```bash
bash scripts/ta_showcase_demo.sh
```

Non-interactive (good for recording logs):

```bash
DEMO_NON_INTERACTIVE=1 bash scripts/ta_showcase_demo.sh
```

## What to say (high-signal points)

- **“This repo is split into data-plane and control-plane.”**
  - Data plane: producer/consumer/reader flows.
  - Control plane: adaptive hot-key sharding + SLO guardrail decisions.
- **“Every control decision is recorded and replayable.”**
  - `capstone-produce` writes a JSONL flight recorder timeline.
  - `flight-replay` makes the incident narrative deterministic.
- **“We treat schema changes as a deployment risk.”**
  - `schema-risk-scan` computes blast radius against a downstream registry.
- **“This is demo-friendly and operator-friendly.”**
  - `doctor` and `status` give fast health signals.
  - The demo scripts generate artifacts under `artifacts/` and logs under `logs/`.

## If something fails live (recovery)

- Docker not ready: `docker info`, then `make up`.
- Admin API not ready: verify `http://localhost:8080/admin/v2/clusters`.
- CLI errors: run `pulsar-lab doctor` and show the checks output.
- Demo reset: `make down && make up` (or `pulsar-lab showcase` has a reset button).

## Optional polish (if time remains)

- Web UI showcase:
  - `make showcase`, open `http://127.0.0.1:8765`
- Fault matrix:
  - `make fault-matrix` then show `artifacts/results/fault_matrix_results.md`

