"""Copy-pasteable usage examples for every pulsar-lab subcommand."""
from __future__ import annotations

EXAMPLES: dict[str, str] = {
    "bootstrap": (
        "pulsar-lab bootstrap \\\n"
        "  --tenant acme --namespace retail --topic orders --partitions 4"
    ),
    "produce": (
        "pulsar-lab produce \\\n"
        "  --topic persistent://acme/retail/orders \\\n"
        "  --count 20 --interval-ms 100 --compression lz4"
    ),
    "consume": (
        "pulsar-lab consume \\\n"
        "  --topic persistent://acme/retail/orders \\\n"
        "  --subscription orders-sub --max-messages 20"
    ),
    "produce-orders": (
        "pulsar-lab produce-orders \\\n"
        "  --topic persistent://acme/retail/orders --count 10"
    ),
    "consume-orders": (
        "pulsar-lab consume-orders \\\n"
        "  --topic persistent://acme/retail/orders \\\n"
        "  --subscription orders-sub --max-messages 10"
    ),
    "capstone-produce": (
        "pulsar-lab capstone-produce \\\n"
        "  --topic persistent://acme/retail/orders \\\n"
        "  --count 30 --key-space 2 \\\n"
        "  --adaptive-min-messages 8 --adaptive-hot-threshold 0.15 \\\n"
        "  --snapshot-file configs/slo_snapshots.json \\\n"
        "  --record-file artifacts/flight/session.jsonl"
    ),
    "flight-replay": (
        "pulsar-lab flight-replay \\\n"
        "  --record-file artifacts/flight/session.jsonl --speed 10"
    ),
    "schema-risk-scan": (
        "pulsar-lab schema-risk-scan \\\n"
        "  --old-schema schemas/order_event_v1.json \\\n"
        "  --new-schema schemas/order_event_v2.json \\\n"
        "  --registry configs/downstream_registry.json"
    ),
    "slo-guardrail-eval": (
        "pulsar-lab slo-guardrail-eval \\\n"
        "  --snapshot-file configs/slo_snapshots.json \\\n"
        "  --max-p99-latency-ms 200 --max-backlog 1000 --max-error-rate 0.05"
    ),
    "consume-dlt": (
        "pulsar-lab consume-dlt \\\n"
        "  --topic persistent://acme/retail/orders \\\n"
        "  --subscription orders-sub --max-redeliver-count 3"
    ),
    "consume-multi": (
        "pulsar-lab consume-multi \\\n"
        "  --topics persistent://acme/retail/orders \\\n"
        "  --topics persistent://acme/retail/returns \\\n"
        "  --subscription fan-out-sub"
    ),
    "retention-get": (
        "pulsar-lab retention-get \\\n"
        "  --tenant acme --namespace retail"
    ),
    "retention-set": (
        "pulsar-lab retention-set \\\n"
        "  --tenant acme --namespace retail \\\n"
        "  --time-minutes 10 --size-mb 100"
    ),
    "verify-ordering": (
        "pulsar-lab verify-ordering \\\n"
        "  --topic persistent://acme/retail/orders \\\n"
        "  --subscription ordering-sub --max-messages 50 \\\n"
        "  --ordering-basis message_id"
    ),
    "retention-policy-demo": (
        "pulsar-lab retention-policy-demo \\\n"
        "  --tenant acme --namespace retail \\\n"
        "  --time-minutes 60 --size-mb 512"
    ),
    "fan-out-demo": (
        "pulsar-lab fan-out-demo \\\n"
        "  --topic persistent://acme/retail/orders \\\n"
        "  --consumers 3 --messages 10"
    ),
    "durable-subscription-demo": (
        "pulsar-lab durable-subscription-demo \\\n"
        "  --topic persistent://acme/retail/orders \\\n"
        "  --first-batch 20 --first-consume 7 --second-batch 10"
    ),
    "load-balance-demo": (
        "pulsar-lab load-balance-demo \\\n"
        "  --topic persistent://acme/retail/orders \\\n"
        "  --consumers 3 --messages 60"
    ),
    "persistence-demo": (
        "pulsar-lab persistence-demo \\\n"
        "  --tenant acme --namespace retail --count 15"
    ),
    "fault-tolerance-demo": (
        "pulsar-lab fault-tolerance-demo \\\n"
        "  --tenant acme --namespace retail \\\n"
        "  --first-batch 20 --first-consume 7 --second-batch 10"
    ),
    "broker-takeover-demo": (
        "# Requires multi-broker Pulsar: make up-cluster\n"
        "pulsar-lab broker-takeover-demo \\\n"
        "  --tenant acme --namespace retail \\\n"
        "  --first-batch 20 --first-consume 7 --second-batch 10"
    ),
    "cluster-rebalance-demo": (
        "# Requires multi-broker Pulsar: make up-cluster\n"
        "pulsar-lab cluster-rebalance-demo \\\n"
        "  --tenant acme --namespace retail \\\n"
        "  --partitions 8 --desired-bundles 4 --stop-broker-container broker-2"
    ),
    "retention-compaction-demo": (
        "pulsar-lab retention-compaction-demo \\\n"
        "  --tenant acme --namespace retail \\\n"
        "  --retention-time-minutes 10 --retention-size-mb 128 --messages 60"
    ),
    "read": (
        "pulsar-lab read \\\n"
        "  --topic persistent://acme/retail/orders \\\n"
        "  --start-message-id earliest --max-messages 20"
    ),
    "hot-key-watch": (
        "# In terminal 1:\n"
        "pulsar-lab capstone-produce --topic persistent://acme/retail/orders "
        "--record-file artifacts/flight/session.jsonl\n\n"
        "# In terminal 2:\n"
        "pulsar-lab hot-key-watch --record-file artifacts/flight/session.jsonl"
    ),
    "status": (
        "pulsar-lab status \\\n"
        "  --admin-url http://localhost:8080 \\\n"
        "  --namespace acme/retail"
    ),
    "doctor": "pulsar-lab doctor",
    "showcase": "pulsar-lab showcase --host 127.0.0.1 --port 8765 --open-browser",
    "init": "pulsar-lab init",
    "config": "pulsar-lab config show",
    "completion": "eval $(pulsar-lab completion bash)",
}
