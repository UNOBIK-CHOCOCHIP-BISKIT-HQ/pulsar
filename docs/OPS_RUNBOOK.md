# Ops Runbook

## 1. Startup

```bash
make up
make install
pulsar-lab bootstrap --tenant acme --namespace retail --topic orders --partitions 4
```

## 2. Health checks

```bash
curl -s http://localhost:8080/admin/v2/clusters
pulsar-lab consume --topic persistent://acme/retail/orders --subscription ops-health --max-messages 1 --timeout-ms 500
```

## 3. Incident triage

1. Confirm broker health and backlog trend.
2. Run guardrail eval against current snapshots.
3. Inspect latest flight recorder file.
4. Replay session to reproduce control/data decisions.

## 4. Replay workflow

```bash
python -m pulsar_lab.cli flight-replay --record-file artifacts/flight/incident_demo.jsonl --speed 20
```

## 5. Fault drill workflow

```bash
bash scripts/run_fault_matrix.sh
cat artifacts/results/fault_matrix_results.md
```

## 6. Common mitigation playbook

- Backlog spike: increase consumer parallelism, evaluate hot keys.
- Latency breach: enable throttling and reduce producer burst rate.
- Error spike: reject low-priority traffic temporarily, isolate failed dependency.
- Schema risk high: block rollout, patch downstream compatibility.
