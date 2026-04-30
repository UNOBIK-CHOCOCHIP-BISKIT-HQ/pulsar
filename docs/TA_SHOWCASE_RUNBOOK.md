# TA Showcase Runbook

This runbook is designed for a strong, end-to-end technical demo.

## 0) Goal and timing

- Duration: 12-18 minutes.
- Show breadth: admin/bootstrap, JSON flow, typed schema flow, multi-topic + reader, DLT policy, capstone controls, replay, schema scanner, SLO evaluator.
- Show depth: explain why each subsystem exists and what production risk it addresses.

## 1) Pre-demo setup (5 minutes before TA arrives)

From repo root:

```bash
cd /Users/harpreetsingh/Desktop/pulsar
python -m pip install -e .
make up
pulsar-lab doctor
```

Sanity check broker:

```bash
pulsar-lab status
```

## 2) One-command full showcase (recommended)

Interactive mode with pauses at each stage:

```bash
bash scripts/ta_showcase_demo.sh
```

Non-interactive recording run:

```bash
DEMO_NON_INTERACTIVE=1 bash scripts/ta_showcase_demo.sh
```

This script executes all major commands and writes a timestamped log under `logs/`.

## 3) Manual live flow (if you want to narrate each step)

Open two terminals.

### Terminal 1 — main flow

```bash
cd /Users/harpreetsingh/Desktop/pulsar
python -m pip install -e .
make up

pulsar-lab config set service_url=pulsar://localhost:6650
pulsar-lab config set admin_url=http://localhost:8080
pulsar-lab config set cluster=standalone
pulsar-lab config show

pulsar-lab doctor
pulsar-lab status --namespace acme/retail

pulsar-lab bootstrap --tenant acme --namespace retail --topic orders --partitions 4
pulsar-lab bootstrap --tenant acme --namespace retail --topic returns --partitions 2
pulsar-lab bootstrap --tenant acme --namespace retail --topic orders_typed --partitions 2

pulsar-lab produce --topic persistent://acme/retail/orders --count 12 --interval-ms 30 --key-space 4 --async
pulsar-lab produce --topic persistent://acme/retail/returns --count 6 --interval-ms 20 --key-space 2

pulsar-lab consume-multi \
  --topics persistent://acme/retail/orders \
  --topics persistent://acme/retail/returns \
  --subscription ta-multi-sub \
  --max-messages 8

pulsar-lab consume --topic persistent://acme/retail/orders --subscription orders-sub --initial-position earliest --max-messages 12
pulsar-lab read --topic persistent://acme/retail/orders --start-message-id earliest --max-messages 3

pulsar-lab produce-orders --topic persistent://acme/retail/orders_typed --count 6
pulsar-lab consume-orders --topic persistent://acme/retail/orders_typed --subscription typed-orders-sub --max-messages 6

pulsar-lab consume-dlt --topic persistent://acme/retail/orders --subscription dlt-demo-sub --max-messages 4
```

### Terminal 2 — live capstone dashboard

```bash
cd /Users/harpreetsingh/Desktop/pulsar
rm -f artifacts/flight/ta_showcase_session.jsonl
pulsar-lab hot-key-watch --record-file artifacts/flight/ta_showcase_session.jsonl --refresh-interval 0.3 --max-iterations 25 --tail 120
```

### Back to Terminal 1 — capstone controls + post-analysis

```bash
pulsar-lab capstone-produce \
  --topic persistent://acme/retail/orders \
  --count 40 \
  --interval-ms 10 \
  --key-space 2 \
  --adaptive-min-messages 8 \
  --adaptive-hot-threshold 0.15 \
  --adaptive-max-shards 8 \
  --guardrail-type pid \
  --snapshot-file configs/slo_snapshots.json \
  --record-file artifacts/flight/ta_showcase_session.jsonl

pulsar-lab flight-replay --record-file artifacts/flight/ta_showcase_session.jsonl --speed 12 --max-events 35

pulsar-lab schema-risk-scan \
  --old-schema schemas/order_event_v1.json \
  --new-schema schemas/order_event_v2.json \
  --registry configs/downstream_registry.json \
  --output-json artifacts/results/ta_schema_risk_report.json \
  --output-markdown artifacts/results/ta_schema_risk_report.md

pulsar-lab slo-guardrail-eval \
  --snapshot-file configs/slo_snapshots.json \
  --max-p99-latency-ms 200 \
  --max-backlog 1000 \
  --max-error-rate 0.05 \
  --soft-limit-ratio 0.8

pulsar-lab status --namespace acme/retail --topic acme/retail/orders
```

## 4) TA talking points (high signal)

- We built both data-plane flows (produce/consume/read) and control-plane safeguards (guardrail, adaptive sharding).
- We can replay decisions deterministically from `flight-recorder` logs.
- Schema changes are scored against downstream consumers before rollout.
- The same repo includes reproducibility assets (`benchmarks`, `fault matrix`, `incident replay`) to prove engineering rigor.

## 5) Optional finishing command

Run the full reproducibility artifact suite:

```bash
make capstone-experiments
```

## 6) Teardown

```bash
make down
```
