from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Sequence

from .admin import PulsarAdmin, PulsarAdminError
from .capstone import (
    AdaptiveKeyPartitioner,
    FlightRecorder,
    ReplayOptions,
    SLOGuardrailController,
    SLOTargets,
    load_snapshot_sequence,
    replay_recording,
    scan_schema_risk,
)
from .capstone.schema_risk import render_schema_risk_markdown
from .config import load_settings
from .consumer import consume_json_messages, consume_order_events
from .producer import produce_capstone_messages, produce_json_messages, produce_order_events


def _print_json(data: object) -> None:
    print(json.dumps(data, indent=2, sort_keys=True))


def _write_if_requested(path: str | None, contents: str) -> None:
    if not path:
        return
    out_path = Path(path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(contents, encoding="utf-8")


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

    capstone_produce = subparsers.add_parser(
        "capstone-produce",
        help="Produce with adaptive partitioning + SLO guardrail + flight recording",
    )
    capstone_produce.add_argument("--service-url", default=settings.service_url)
    capstone_produce.add_argument("--topic", required=True)
    capstone_produce.add_argument("--count", type=int, default=50)
    capstone_produce.add_argument("--interval-ms", type=int, default=0)
    capstone_produce.add_argument("--key-space", type=int, default=8)
    capstone_produce.add_argument("--compression", choices=["none", "lz4", "zlib", "zstd", "snappy"], default="lz4")
    capstone_produce.add_argument("--no-batching", action="store_true")
    capstone_produce.add_argument("--adaptive-window-size", type=int, default=500)
    capstone_produce.add_argument("--adaptive-min-messages", type=int, default=40)
    capstone_produce.add_argument("--adaptive-hot-threshold", type=float, default=0.20)
    capstone_produce.add_argument("--adaptive-max-shards", type=int, default=8)
    capstone_produce.add_argument("--guardrail-max-p99-latency-ms", type=float, default=200.0)
    capstone_produce.add_argument("--guardrail-max-backlog", type=int, default=1000)
    capstone_produce.add_argument("--guardrail-max-error-rate", type=float, default=0.05)
    capstone_produce.add_argument("--guardrail-soft-limit-ratio", type=float, default=0.8)
    capstone_produce.add_argument("--snapshot-file", default=None)
    capstone_produce.add_argument("--record-file", default=None)

    flight_replay = subparsers.add_parser("flight-replay", help="Replay timeline from flight recorder")
    flight_replay.add_argument("--record-file", required=True)
    flight_replay.add_argument("--speed", type=float, default=1.0)
    flight_replay.add_argument("--max-events", type=int, default=None)

    schema_risk_scan = subparsers.add_parser("schema-risk-scan", help="Predict schema blast radius")
    schema_risk_scan.add_argument("--old-schema", required=True)
    schema_risk_scan.add_argument("--new-schema", required=True)
    schema_risk_scan.add_argument("--registry", required=True)
    schema_risk_scan.add_argument("--output-json", default=None)
    schema_risk_scan.add_argument("--output-markdown", default=None)

    slo_eval = subparsers.add_parser("slo-guardrail-eval", help="Evaluate SLO guardrail decisions")
    slo_eval.add_argument("--snapshot-file", required=True)
    slo_eval.add_argument("--max-p99-latency-ms", type=float, default=200.0)
    slo_eval.add_argument("--max-backlog", type=int, default=1000)
    slo_eval.add_argument("--max-error-rate", type=float, default=0.05)
    slo_eval.add_argument("--soft-limit-ratio", type=float, default=0.8)

    return parser


def _capstone_produce_payload(args: argparse.Namespace) -> dict[str, Any]:
    partitioner = AdaptiveKeyPartitioner(
        window_size=args.adaptive_window_size,
        min_messages_for_adaptation=args.adaptive_min_messages,
        hot_key_threshold=args.adaptive_hot_threshold,
        max_shards=args.adaptive_max_shards,
    )

    guardrail = SLOGuardrailController(
        targets=SLOTargets(
            max_p99_latency_ms=args.guardrail_max_p99_latency_ms,
            max_backlog=args.guardrail_max_backlog,
            max_error_rate=args.guardrail_max_error_rate,
        ),
        soft_limit_ratio=args.guardrail_soft_limit_ratio,
    )

    snapshots = load_snapshot_sequence(args.snapshot_file) if args.snapshot_file else None
    recorder = FlightRecorder(args.record_file) if args.record_file else None

    result = produce_capstone_messages(
        service_url=args.service_url,
        topic=args.topic,
        count=args.count,
        interval_ms=args.interval_ms,
        key_space=args.key_space,
        compression=args.compression,
        batching_enabled=not args.no_batching,
        partitioner=partitioner,
        guardrail=guardrail,
        snapshots=snapshots,
        recorder=recorder,
    )

    payload = {
        "status": "ok",
        "produced": result["produced_count"],
        "rejected": result["rejected_count"],
        "throttled": result["throttled_count"],
        "hot_keys": result["hot_keys"],
        "messages": result["produced"],
    }
    if args.record_file:
        payload["record_file"] = args.record_file
    return payload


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

    if args.command == "capstone-produce":
        payload = _capstone_produce_payload(args)
        _print_json(payload)
        return 0

    if args.command == "flight-replay":
        events = replay_recording(
            path=args.record_file,
            options=ReplayOptions(speed=args.speed, max_events=args.max_events),
        )
        _print_json(
            {
                "status": "ok",
                "record_file": args.record_file,
                "replayed_events": len(events),
                "events": events,
            }
        )
        return 0

    if args.command == "schema-risk-scan":
        report = scan_schema_risk(
            old_schema_path=args.old_schema,
            new_schema_path=args.new_schema,
            registry_path=args.registry,
        )
        report_json = json.dumps(report.to_dict(), indent=2, sort_keys=True)
        _write_if_requested(args.output_json, report_json + "\n")
        _write_if_requested(args.output_markdown, render_schema_risk_markdown(report))
        print(report_json)
        return 0

    if args.command == "slo-guardrail-eval":
        controller = SLOGuardrailController(
            targets=SLOTargets(
                max_p99_latency_ms=args.max_p99_latency_ms,
                max_backlog=args.max_backlog,
                max_error_rate=args.max_error_rate,
            ),
            soft_limit_ratio=args.soft_limit_ratio,
        )
        snapshots = load_snapshot_sequence(args.snapshot_file)
        decisions = [
            {
                "snapshot": {
                    "p99_latency_ms": snap.p99_latency_ms,
                    "backlog": snap.backlog,
                    "error_rate": snap.error_rate,
                },
                "decision": controller.decide(snapshot=snap).__dict__,
            }
            for snap in snapshots
        ]
        _print_json({"status": "ok", "decisions": decisions})
        return 0

    parser.error(f"unknown command: {args.command}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
