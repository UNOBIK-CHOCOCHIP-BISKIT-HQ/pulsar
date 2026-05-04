# Project Journey: From Naive to Complex

This document traces the evolution of the Pulsar Lab project, capturing how it grew from a simple, basic messaging proof-of-concept into a complex, resilient, and visually rich streaming platform.

## At a glance: what exists today

- **Local Pulsar runtime**: `docker-compose.yml` (+ `make up`).
- **Python package + CLI**: `src/pulsar_lab/cli.py` (`pulsar-lab ...`) with `pretty/json/quiet` output modes.
- **Admin bootstrap**: `src/pulsar_lab/admin.py` to create `tenant/namespace/partitioned topic`.
- **Producers/consumers**: JSON + typed schema (`src/pulsar_lab/producer.py`, `src/pulsar_lab/consumer.py`, `src/pulsar_lab/models.py`).
- **Capstone subsystems**: adaptive partitioner, SLO guardrail, schema risk scanning, flight recorder + replay (`src/pulsar_lab/capstone/`).
- **Showcase UX**: rich TUI (`src/pulsar_lab/tui/`) + web demo (`src/pulsar_lab/showcase.py`, `src/pulsar_lab/web/`).
- **Reproducibility track**: benchmark harness (`benchmarks/`), fault injection (`scripts/run_fault_matrix.sh`), infra skeletons (`infra/helm`, `infra/terraform`), spec (`specs/PulsarCapstone.tla`).

## Timeline (naive → capstone)

```mermaid
flowchart LR
  P1["Phase 1: Naive AF foundations\nDocker + bootstrap + produce/consume"] --> P2["Phase 2: Typed data + subscriptions\nJsonSchema + consumer modes + DLT/reader"]
  P2 --> P3["Phase 3: Capstone subsystems\nAdaptive partitioner + SLO guardrail + flight recorder + schema risk gate"]
  P3 --> P4["Phase 4: UX + visibility\nRich TUI + web showcase + dashboards"]
  P4 --> P5["Phase 5: Repro + research hooks\nBenchmarks + fault injection + infra + TLA+ spec + paper artifacts"]
```

## Phase 1: The "Naive AF" Foundations

At its inception, this repository was focused purely on establishing a functional baseline with Apache Pulsar. It answered the question: *Can we get a broker running and pass messages back and forth in Python?*

### What we did:
*   **Dockerized Broker**: Set up a standalone Apache Pulsar instance using Docker Compose (`docker-compose.yml`), removing the headache of manual JVM configuration.
*   **Basic Produce & Consume**: Implemented barebones Python scripts to send and receive raw string or JSON payloads.
*   **Admin API Integration**: Built `src/pulsar_lab/admin.py` to programmatically provision `tenants`, `namespaces`, and `partitioned topics` without relying on shell scripts or the `pulsar-admin` CLI.
*   **CLI Interface**: Wrapped these primitives in a Python CLI (`pulsar-lab bootstrap`, `pulsar-lab produce`, `pulsar-lab consume`) with both human (`--output pretty`) and machine (`--output json`) outputs.

### Diagram: basic happy-path messaging

```mermaid
sequenceDiagram
  participant Dev as You
  participant CLI as pulsar-lab
  participant Admin as Admin API
  participant Broker as Pulsar Broker
  participant Cons as Consumer

  Dev->>CLI: bootstrap (tenant/namespace/topic)
  CLI->>Admin: REST calls
  Admin->>Broker: provision resources
  Broker-->>CLI: ok

  Dev->>CLI: produce (JSON)
  CLI->>Broker: send messages (partition key)

  Dev->>CLI: consume
  CLI->>Cons: start subscription
  Cons->>Broker: subscribe
  Broker-->>Cons: deliver messages
  Cons-->>Broker: ack
```

*At this stage, the project was functional but naive. It assumed a happy path: uniform traffic, well-behaved schemas, and no infrastructure failures.*

---

## Phase 2: Typed Data & Advanced Subscriptions

Once the pipes were connected, we needed to handle structured data and scale consumer processing.

### What we did:
*   **Schema Enforcement**: Introduced Pulsar's `JsonSchema` to enforce typed data payloads. We created the `OrderEvent` model (`src/pulsar_lab/models.py`) so the broker could reject invalid messages at the edge.
*   **Subscription Modes**: Enhanced the consumer implementation to support Pulsar's four core subscription types:
    *   `Exclusive`: Strict single-consumer processing.
    *   `Failover`: Active-standby HA processing.
    *   `Shared`: Round-robin load balancing.
    *   `Key_Shared`: Hashed routing guaranteeing order per-key while scaling out.
*   **Dead Letter Topics (DLT)**: Added capabilities to route poison-pill messages to a DLT after a defined number of unacknowledged retries.

### Diagram: typed schema + DLT

```mermaid
flowchart LR
  App[Producer: OrderEvent] -->|JsonSchema| Broker[(Pulsar Broker)]
  Broker -->|deliver| Cons[Consumer]
  Cons -->|ack ok| Broker
  Cons -->|nack/timeout| Retry[Retry / redelivery]
  Retry --> Cons
  Retry -->|max retries| DLT[(Dead Letter Topic)]
  DLT --> DLTC[DLT Consumer]
```

---

## Phase 3: The Complex Capstone Subsystems

This phase transformed the project from a tutorial into a robust, production-grade showcase. We addressed real-world distributed systems challenges: uneven load, schema regressions, and systemic cascading failures.

### What we did:
*   **Adaptive Key Partitioner**: The naive approach hashed keys statically, meaning one "hot key" would crush a single partition. We built a sliding-window partitioner (`src/pulsar_lab/capstone/adaptive_partitioner.py`) that detects hot keys and deterministically shards only the offenders.
*   **SLO Guardrail Controller**: We implemented a control plane (`src/pulsar_lab/capstone/slo_guardrail.py`) that evaluates snapshots of latency, backlog, and error rate against targets and chooses `allow`, `throttle`, or `reject` to protect system health.
*   **Flight Recorder & Replay**: To debug transient issues, we built an append-only JSONL flight recorder (`src/pulsar_lab/capstone/flight_recorder.py`) plus replay tooling to deterministically recreate incidents.
*   **Schema Risk Scanner + Gate**: We added schema diffing and blast-radius scoring (`src/pulsar_lab/capstone/schema_risk.py`, `src/pulsar_lab/capstone/schema_risk_gate.py`) to block risky schema changes pre-deploy.

### Diagram: capstone data path (adaptive + guardrail + recording)

```mermaid
flowchart LR
  P[capstone-produce] --> AKP[Adaptive Key Partitioner]
  AKP --> SLO[SLO Guardrail]
  SLO -->|allow| Broker[(Pulsar Broker)]
  SLO -->|throttle| P
  SLO -->|reject| Reject[Reject counter / summary]
  Broker --> Cons[Consumer(s)]
  P -. decisions .-> FR[Flight Recorder (JSONL)]
  AKP -. routing .-> FR
  SLO -. decisions .-> FR
  Cons -. outcomes .-> FR
  FR --> Replay[Replay Engine]
```

### Diagram: schema change gate

```mermaid
sequenceDiagram
  participant Dev as Developer
  participant Gate as Schema Risk Gate
  participant Scan as Schema Risk Scanner
  participant Reg as Downstream Registry

  Dev->>Gate: propose schema v2
  Gate->>Scan: diff v1 vs v2
  Scan->>Reg: load consumers/criticality metadata
  Reg-->>Scan: registry snapshot
  Scan-->>Gate: risk score + blast radius table
  alt risk <= threshold
    Gate-->>Dev: PASS (safe to deploy)
  else risk > threshold
    Gate-->>Dev: FAIL (block / require review)
  end
```

---

## Phase 4: Web UI & Real-Time Visualization

To make these complex backend systems tangible, we brought the adaptive logic to the frontend, ensuring the user could *see* the system balancing load.

### What we did:
*   **Rich Terminal UI (TUI)**: Upgraded the CLI to use `rich` for dynamic tables, progress bars, and live terminal dashboards (`hot-key-watch`).
*   **Web Showcase App**: Built a web dashboard (`src/pulsar_lab/web/`) driven by a tiny Python server (`src/pulsar_lab/showcase.py`).
    *   The server runs a scripted, TA-friendly storyline (bootstrap → typed demo → capstone produce → replay → schema risk → SLO eval).
    *   The frontend renders live status and provides “one button” controls to run stages and open artifacts.

### Diagram: showcase orchestration

```mermaid
flowchart TD
  Browser[Web UI] -->|HTTP| Showcase[Showcase Server]
  Showcase -->|runs| CLI[pulsar-lab commands]
  CLI --> Pulsar[(Pulsar)]
  CLI --> Artifacts[(artifacts/ session files)]
  Browser -->|view| Artifacts
```

*The result is an end-to-end platform that not only proves complex distributed system concepts in Python but also visually demonstrates them in a premium, accessible way.*

---

## Phase 5: Reproducibility, ops, and research hooks

Once the “core story” was solid, we added the stuff that makes it feel like a real systems project: repeatable experiments, controlled failure injection, and artifacts you can hand to a TA and say “run this”.

### What we did:
* **Benchmark harness**: Deterministic experiment runner (`benchmarks/run_experiments.py`) that writes CSV/Markdown summaries and plot artifacts into `artifacts/`.
* **Fault injection matrix**: A scripted set of failure scenarios (`docs/FAULT_INJECTION_MATRIX.md`, `scripts/run_fault_matrix.sh`) with expected behaviors.
* **One-click reproducibility**: Helper scripts like `scripts/run_experiments.sh` and `scripts/reproduce_paper_results.sh`.
* **Infra skeletons**: Early deployment artifacts under `infra/helm/` and `infra/terraform/` to show the “real-world target” even if the local demo is Docker-first.
* **Formal spec hook**: A TLA+ spec (`specs/PulsarCapstone.tla`) to frame safety/liveness thinking around the capstone control-plane decisions.

### Diagram: experiments + artifacts loop

```mermaid
flowchart LR
  Run[run_experiments.py] --> Profiles[profiles.json]
  Run --> Workload[produce/consume scenarios]
  Workload --> Pulsar[(Pulsar)]
  Pulsar --> Metrics[latency/throughput samples]
  Metrics --> Summaries[CSV + Markdown + SVG]
  Summaries --> Artifacts[(artifacts/)]
```

---

## Where to go next (docs map)

- `docs/getting-started.md`: run locally.
- `docs/architecture.md`: code map + high-level flows.
- `docs/CAPSTONE_OVERVIEW.md` + `docs/DESIGN_DOC.md`: deeper subsystem intent and tradeoffs.
- `docs/TA_SHOWCASE_RUNBOOK.md`: narrated live demo script.
- `docs/BENCHMARK_HARNESS.md` + `docs/FAULT_INJECTION_MATRIX.md`: reproducible measurement + failure injection.
