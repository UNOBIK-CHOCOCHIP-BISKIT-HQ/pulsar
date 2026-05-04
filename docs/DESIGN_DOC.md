# Design Doc: Pulsar Capstone Extensions

## 1. System goals

- Survive realistic failure modes with explicit safeguards.
- Defend SLOs through proactive flow-control decisions.
- Prevent schema regressions before deploy.
- Provide replayable incident timelines for debugging.

## 2. Signature subsystems

## 2.1 Adaptive Key Partitioner

Location: `src/pulsar_lab/capstone/adaptive_partitioner.py`

```mermaid
sequenceDiagram
    participant Producer
    participant AdaptivePartitioner
    participant KeyWindow
    participant Broker

    Producer->>AdaptivePartitioner: Get Route (Key: "K1", MsgID: 42)
    AdaptivePartitioner->>KeyWindow: Record "K1" observation
    KeyWindow-->>AdaptivePartitioner: Return current ratio (e.g. 0.18)
    
    alt Ratio > Threshold (Hot Key)
        AdaptivePartitioner->>AdaptivePartitioner: Hash MsgID -> Shard (e.g. "K1_shard_3")
        AdaptivePartitioner-->>Producer: Return "K1_shard_3"
    else Ratio <= Threshold (Normal Key)
        AdaptivePartitioner-->>Producer: Return "K1"
    end
    
    Producer->>Broker: Send Message with partitioned key
```

Core design:

- Maintains a sliding key-distribution window.
- Detects hot keys by ratio threshold.
- Splits only hot keys into deterministic shards using event-id hashing.
- Preserves original ordering behavior for non-hot keys.

Tradeoff:

- Hot-key sharding can relax strict per-key ordering for that key family.
- This is intentional and explicit when saturation risk exceeds threshold.

## 2.2 Flight Recorder + Replay

Location: `src/pulsar_lab/capstone/flight_recorder.py`

Core design:

- Writes append-only JSONL timeline events (`event_type`, `stream`, `payload`, `metadata`).
- Captures key decisions, guardrail outcomes, and producer send events.
- Replays recorded timelines with speed control for deterministic incident walkthroughs.

## 2.3 Schema Risk Scanner

Location: `src/pulsar_lab/capstone/schema_risk.py`

Core design:

- Diffs old/new JSON schemas.
- Detects added, removed, type-changed, and required-field changes.
- Uses downstream registry metadata (criticality + required fields).
- Outputs risk score and blast-radius table.

## 2.4 SLO Guardrail Controller

Location: `src/pulsar_lab/capstone/slo_guardrail.py`

Core design:

- Evaluates snapshot ratios for latency/backlog/error against SLO targets.
- `allow`: healthy headroom.
- `throttle`: near budget exhaustion.
- `reject`: hard SLO breach to protect system integrity.

## 3. Data plane and control plane interaction

```mermaid
graph TD
    subgraph Control Plane
        SLO[SLO Guardrail Controller]
        SR[Schema Risk Scanner]
    end

    subgraph Data Plane
        PROD[Producer]
        ADAPT[Adaptive Partitioner]
        REC[Flight Recorder]
        BROKER[(Pulsar Broker)]
    end

    SR -- Block on high risk --> PROD
    PROD --> ADAPT
    ADAPT --> SLO
    
    SLO -- Allow --> BROKER
    SLO -- Throttle/Reject --> PROD
    
    PROD -. Record action .-> REC
    SLO -. Record decision .-> REC
```

1. Producer obtains base partition key.
2. Adaptive partitioner may rewrite to hot shard key.
3. Guardrail evaluates current snapshot and action.
4. Producer sends, throttles, or rejects.
5. Flight recorder logs all decisions and outcomes.

## 4. Invariants

- No silent schema break without scanner signal.
- No untracked control-plane decision (flight recorder captures it).
- SLO guardrail decisions are explainable and reproducible from snapshots.

## 5. Future research hooks

- Replace threshold policy with PID/MPC controller.
- Learn partitioning policy from online skew and lag dynamics.
- Correlate replay events with traces/metrics for causal debugging.
