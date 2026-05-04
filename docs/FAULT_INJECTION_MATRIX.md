# Fault Injection Matrix

| Scenario | Injection | Expected Behavior | Validation Method |
|---|---|---|---|
| Broker crash | `docker restart pulsar-standalone` | short disruption, recovery without message loss | `pulsar-lab fault-tolerance-demo` or `make persistence-demo` |
| Broker pause | `docker pause` for 5s | guardrail moves from allow to throttle/reject under pressure | `slo-guardrail-eval` |
| Stuck consumer | low timeout/processing stall | backlog increases, alerts and guardrail trigger | benchmark + consume timeout path |
| Schema break | v1 -> incompatible v2 | scanner reports high/critical risk | `schema-risk-scan` output |
| Hot partition storm | skewed key distribution | adaptive sharding activates for hot keys | capstone-produce hot-key snapshot |

Run matrix script:

```bash
bash scripts/run_fault_matrix.sh
```
