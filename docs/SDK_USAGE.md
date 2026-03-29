# SDK Usage

The capstone subsystems are exposed as importable SDK APIs.

```python
from pulsar_lab.sdk import (
    AdaptiveKeyPartitioner,
    FlightRecorder,
    SLOGuardrailController,
    SLOTargets,
    SystemSnapshot,
    replay_recording,
    scan_schema_risk,
)

partitioner = AdaptiveKeyPartitioner(window_size=500, hot_key_threshold=0.2)
recorder = FlightRecorder("artifacts/flight/sdk_session.jsonl")

controller = SLOGuardrailController(
    targets=SLOTargets(max_p99_latency_ms=200, max_backlog=1000, max_error_rate=0.05)
)

decision = controller.decide(SystemSnapshot(p99_latency_ms=180, backlog=900, error_rate=0.02))
print(decision.action)
```

This allows external services to reuse policy and analysis components without invoking CLI wrappers.
