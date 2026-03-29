from __future__ import annotations

import argparse
import json
import sys
from typing import Sequence

from .admin import PulsarAdmin, PulsarAdminError
from .config import load_settings
from .consumer import consume_json_messages, consume_order_events
from .producer import produce_json_messages, produce_order_events


def _print_json(data: object) -> None:
    print(json.dumps(data, indent=2, sort_keys=True))


def _build_parser() -> argparse.ArgumentParser:
    settings = load_settings()

    parser = argparse.ArgumentParser(
        prog="pulsar-lab",
        description="End-to-end Apache Pulsar demo CLI in Python",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    bootstrap = subparsers.add_parser("bootstrap", help="Create tenant/namespace/partitioned topic")
    bootstrap.add_argument("--admin-url", default=settings.admin_url)
    bootstrap.add_argument("--cluster", default=settings.cluster)
    bootstrap.add_argument("--tenant", required=True)
    bootstrap.add_argument("--namespace", required=True)
    bootstrap.add_argument("--topic", required=True, help="Topic short name, e.g. orders")
    bootstrap.add_argument("--partitions", type=int, default=4)

    produce = subparsers.add_parser("produce", help="Produce JSON messages")
    produce.add_argument("--service-url", default=settings.service_url)
    produce.add_argument("--topic", required=True)
    produce.add_argument("--count", type=int, default=10)
    produce.add_argument("--interval-ms", type=int, default=0)
    produce.add_argument("--key-space", type=int, default=8)
    produce.add_argument("--compression", choices=["none", "lz4", "zlib", "zstd", "snappy"], default="lz4")
    produce.add_argument("--no-batching", action="store_true")

    consume = subparsers.add_parser("consume", help="Consume JSON messages")
    consume.add_argument("--service-url", default=settings.service_url)
    consume.add_argument("--topic", required=True)
    consume.add_argument("--subscription", required=True)
    consume.add_argument("--consumer-name", default="pulsar-lab-json-consumer")
    consume.add_argument("--consumer-type", choices=["exclusive", "shared", "failover", "key_shared"], default="shared")
    consume.add_argument("--initial-position", choices=["latest", "earliest"], default="earliest")
    consume.add_argument("--max-messages", type=int, default=10)
    consume.add_argument("--timeout-ms", type=int, default=5000)

    produce_orders = subparsers.add_parser("produce-orders", help="Produce typed OrderEvent messages")
    produce_orders.add_argument("--service-url", default=settings.service_url)
    produce_orders.add_argument("--topic", required=True)
    produce_orders.add_argument("--count", type=int, default=10)
    produce_orders.add_argument("--interval-ms", type=int, default=0)

    consume_orders = subparsers.add_parser("consume-orders", help="Consume typed OrderEvent messages")
    consume_orders.add_argument("--service-url", default=settings.service_url)
    consume_orders.add_argument("--topic", required=True)
    consume_orders.add_argument("--subscription", required=True)
    consume_orders.add_argument("--consumer-name", default="pulsar-lab-order-consumer")
    consume_orders.add_argument("--max-messages", type=int, default=10)
    consume_orders.add_argument("--timeout-ms", type=int, default=5000)

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    if args.command == "bootstrap":
        admin = PulsarAdmin(admin_url=args.admin_url, cluster=args.cluster)
        try:
            admin.healthcheck()
            result = admin.bootstrap(
                tenant=args.tenant,
                namespace=args.namespace,
                topic=args.topic,
                partitions=args.partitions,
            )
        except PulsarAdminError as exc:
            print(f"bootstrap failed: {exc}", file=sys.stderr)
            return 1
        _print_json(
            {
                "status": "ok",
                "tenant": result.tenant,
                "namespace": result.namespace,
                "topic": result.topic,
                "partitions": result.partitions,
            }
        )
        return 0

    if args.command == "produce":
        messages = produce_json_messages(
            service_url=args.service_url,
            topic=args.topic,
            count=args.count,
            interval_ms=args.interval_ms,
            key_space=args.key_space,
            compression=args.compression,
            batching_enabled=not args.no_batching,
        )
        _print_json({"status": "ok", "produced": len(messages), "messages": messages})
        return 0

    if args.command == "consume":
        messages = consume_json_messages(
            service_url=args.service_url,
            topic=args.topic,
            subscription=args.subscription,
            consumer_name=args.consumer_name,
            consumer_type=args.consumer_type,
            initial_position=args.initial_position,
            max_messages=args.max_messages,
            timeout_ms=args.timeout_ms,
        )
        _print_json({"status": "ok", "consumed": len(messages), "messages": messages})
        return 0

    if args.command == "produce-orders":
        messages = produce_order_events(
            service_url=args.service_url,
            topic=args.topic,
            count=args.count,
            interval_ms=args.interval_ms,
        )
        _print_json({"status": "ok", "produced": len(messages), "messages": messages})
        return 0

    if args.command == "consume-orders":
        messages = consume_order_events(
            service_url=args.service_url,
            topic=args.topic,
            subscription=args.subscription,
            consumer_name=args.consumer_name,
            max_messages=args.max_messages,
            timeout_ms=args.timeout_ms,
        )
        _print_json({"status": "ok", "consumed": len(messages), "messages": messages})
        return 0

    parser.error(f"unknown command: {args.command}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
