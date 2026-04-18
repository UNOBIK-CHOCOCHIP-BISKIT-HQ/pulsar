# CLI Demos (Secondary / Troubleshooting Path)

These examples show terminal interactions when not using the primary web showcase (`make showcase`).

## Demo 1: End-to-end JSON flow

```bash
$ make up
$ python -m pip install -e .
$ pulsar-lab bootstrap --tenant acme --namespace retail --topic orders --partitions 4
{
  "namespace": "retail",
  "partitions": 4,
  "status": "ok",
  "tenant": "acme",
  "topic": "persistent://acme/retail/orders"
}

$ pulsar-lab produce --topic persistent://acme/retail/orders --count 3
{
  "messages": [
    {
      "message_id": "...",
      "partition_key": "customer-1",
      "payload": {
        "amount": 314.18,
        "created_at": "2026-03-30T...+00:00",
        "event_id": "...",
        "event_type": "order.created",
        "sequence": 1
      }
    }
  ],
  "produced": 3,
  "status": "ok"
}

$ pulsar-lab consume --topic persistent://acme/retail/orders --subscription orders-sub --max-messages 3
{
  "consumed": 3,
  "messages": [
    {
      "message_id": "...",
      "partition_key": "customer-1",
      "payload": {
        "amount": 314.18,
        "created_at": "2026-03-30T...+00:00",
        "event_id": "...",
        "event_type": "order.created",
        "sequence": 1
      },
      "properties": {
        "kind": "json-demo",
        "source": "pulsar-lab"
      }
    }
  ],
  "status": "ok"
}
```

## Demo 2: Typed schema flow

```bash
$ pulsar-lab bootstrap --tenant acme --namespace retail --topic orders_typed --partitions 2
$ pulsar-lab produce-orders --topic persistent://acme/retail/orders_typed --count 2
{
  "messages": [
    {
      "amount": 27.75,
      "customer_id": "customer-02",
      "message_id": "...",
      "order_id": "ord-00001"
    }
  ],
  "produced": 2,
  "status": "ok"
}

$ pulsar-lab consume-orders --topic persistent://acme/retail/orders_typed --subscription typed-orders-sub --max-messages 2
{
  "consumed": 2,
  "messages": [
    {
      "amount": 27.75,
      "created_at": "2026-03-30T...+00:00",
      "currency": "USD",
      "customer_id": "customer-02",
      "message_id": "...",
      "order_id": "ord-00001"
    }
  ],
  "status": "ok"
}
```

## Demo 3: One-command scripted run

```bash
$ make demo
Running Pulsar CLI demo. Logs: logs/cli-demo-20260330-023001.log
Interactive mode is ON.
[demo] Preflight checks
Press Enter to run this step, or type q to quit:
[demo] Start Pulsar standalone container
Press Enter to run this step, or type q to quit:
$ docker compose up -d
...
Pulsar is ready.
$ python -m pulsar_lab.cli bootstrap ...
...
Demo completed successfully.
```

Non-interactive equivalent:

```bash
$ make demo-auto
```

## Useful troubleshooting commands

```bash
# Verify Pulsar admin API
curl -s http://localhost:8080/admin/v2/clusters

# See running container
docker ps | grep pulsar

# Review demo log
ls -1 logs/
```

## Demo 4: Capstone subsystem flow

```bash
$ pulsar-lab capstone-produce \
    --topic persistent://acme/retail/orders \
    --count 20 \
    --key-space 2 \
    --adaptive-min-messages 8 \
    --adaptive-hot-threshold 0.15 \
    --snapshot-file configs/slo_snapshots.json \
    --record-file artifacts/flight/session.jsonl
{
  "hot_keys": [...],
  "produced": 17,
  "rejected": 3,
  "record_file": "artifacts/flight/session.jsonl",
  "status": "ok",
  "throttled": 5
}

$ pulsar-lab flight-replay --record-file artifacts/flight/session.jsonl --speed 10 --max-events 20
$ pulsar-lab schema-risk-scan \
    --old-schema schemas/order_event_v1.json \
    --new-schema schemas/order_event_v2.json \
    --registry configs/downstream_registry.json
$ pulsar-lab slo-guardrail-eval --snapshot-file configs/slo_snapshots.json
```
