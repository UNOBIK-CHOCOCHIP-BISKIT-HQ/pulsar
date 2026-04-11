from __future__ import annotations

import json
import logging
import sys
from pathlib import Path
from typing import Any

import click

from .admin import PulsarAdmin, PulsarAdminError
from .capstone import (
    AdaptiveKeyPartitioner,
    FlightRecorder,
    ReplayOptions,
    SLOGuardrailController,
    SLOTargets,
    SnapshotStore,
    load_snapshot_sequence,
    replay_recording,
    scan_schema_risk,
)
from .capstone.schema_risk import render_schema_risk_markdown
from .capstone.slo_guardrail import PIDGuardrailController
from .config import load_settings
from .consumer import consume_json_messages, consume_order_events, consume_with_dlt, consume_multi_topic
from .dashboard import watch_flight_file
from .producer import produce_capstone_messages, produce_json_messages, produce_json_messages_async, produce_order_events
from .reader import read_from_message_id


def _print_json(data: object) -> None:
    click.echo(json.dumps(data, indent=2, sort_keys=True))


def _write_if_requested(path: str | None, contents: str) -> None:
    if not path:
        return
    out_path = Path(path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(contents, encoding="utf-8")


@click.group()
@click.option(
    "--log-level",
    default="INFO",
    type=click.Choice(["DEBUG", "INFO", "WARNING", "ERROR"], case_sensitive=False),
    help="Set logging level",
    envvar="PULSAR_LAB_LOG_LEVEL",
)
def cli(log_level: str) -> None:
    """End-to-end Apache Pulsar demo CLI in Python."""
    logging.basicConfig(level=getattr(logging, log_level.upper()))


@cli.command("bootstrap")
@click.option("--admin-url", default=lambda: load_settings().admin_url, show_default="$PULSAR_ADMIN_URL")
@click.option("--cluster", default=lambda: load_settings().cluster, show_default="$PULSAR_CLUSTER")
@click.option("--tenant", required=True)
@click.option("--namespace", required=True)
@click.option("--topic", required=True, help="Topic short name, e.g. orders")
@click.option("--partitions", default=4, type=int)
def cmd_bootstrap(admin_url, cluster, tenant, namespace, topic, partitions):
    """Create tenant/namespace/partitioned topic."""
    try:
        admin = PulsarAdmin(admin_url=admin_url, cluster=cluster)
        admin.healthcheck()
        result = admin.bootstrap(tenant=tenant, namespace=namespace, topic=topic, partitions=partitions)
    except Exception as exc:
        click.echo(f"bootstrap failed: {exc}", err=True)
        sys.exit(1)
    _print_json({"status": "ok", "tenant": result.tenant, "namespace": result.namespace,
                  "topic": result.topic, "partitions": result.partitions})


@cli.command("produce")
@click.option("--service-url", default=lambda: load_settings().service_url)
@click.option("--topic", required=True)
@click.option("--count", default=10, type=int)
@click.option("--interval-ms", default=0, type=int)
@click.option("--key-space", default=8, type=int)
@click.option("--compression", default="lz4",
              type=click.Choice(["none", "lz4", "zlib", "zstd", "snappy"]))
@click.option("--no-batching", is_flag=True, default=False)
@click.option("--async", "use_async", is_flag=True, default=False, help="Use async send")
def cmd_produce(service_url, topic, count, interval_ms, key_space, compression, no_batching, use_async):
    """Produce JSON messages."""
    try:
        fn = produce_json_messages_async if use_async else produce_json_messages
        messages = fn(
            service_url=service_url,
            topic=topic,
            count=count,
            interval_ms=interval_ms,
            key_space=key_space,
            compression=compression,
            batching_enabled=not no_batching,
        )
        _print_json({"status": "ok", "produced": len(messages), "messages": messages})
    except Exception as exc:
        click.echo(f"produce failed: {exc}", err=True)
        sys.exit(1)


@cli.command("consume")
@click.option("--service-url", default=lambda: load_settings().service_url)
@click.option("--topic", required=True)
@click.option("--subscription", required=True)
@click.option("--consumer-name", default="pulsar-lab-json-consumer")
@click.option("--consumer-type", default="shared",
              type=click.Choice(["exclusive", "shared", "failover", "key_shared"]))
@click.option("--initial-position", default="earliest", type=click.Choice(["latest", "earliest"]))
@click.option("--max-messages", default=10, type=int)
@click.option("--timeout-ms", default=5000, type=int)
@click.option("--retry", is_flag=True, default=False, help="Enable retry topic")
def cmd_consume(service_url, topic, subscription, consumer_name, consumer_type, initial_position,
                max_messages, timeout_ms, retry):
    """Consume JSON messages."""
    try:
        messages = consume_json_messages(
            service_url=service_url,
            topic=topic,
            subscription=subscription,
            consumer_name=consumer_name,
            consumer_type=consumer_type,
            initial_position=initial_position,
            max_messages=max_messages,
            timeout_ms=timeout_ms,
            retry_enable=retry,
        )
        _print_json({"status": "ok", "consumed": len(messages), "messages": messages})
    except Exception as exc:
        click.echo(f"consume failed: {exc}", err=True)
        sys.exit(1)


@cli.command("produce-orders")
@click.option("--service-url", default=lambda: load_settings().service_url)
@click.option("--topic", required=True)
@click.option("--count", default=10, type=int)
@click.option("--interval-ms", default=0, type=int)
def cmd_produce_orders(service_url, topic, count, interval_ms):
    """Produce typed OrderEvent messages."""
    try:
        messages = produce_order_events(
            service_url=service_url, topic=topic, count=count, interval_ms=interval_ms)
        _print_json({"status": "ok", "produced": len(messages), "messages": messages})
    except Exception as exc:
        click.echo(f"produce-orders failed: {exc}", err=True)
        sys.exit(1)


@cli.command("consume-orders")
@click.option("--service-url", default=lambda: load_settings().service_url)
@click.option("--topic", required=True)
@click.option("--subscription", required=True)
@click.option("--consumer-name", default="pulsar-lab-order-consumer")
@click.option("--max-messages", default=10, type=int)
@click.option("--timeout-ms", default=5000, type=int)
def cmd_consume_orders(service_url, topic, subscription, consumer_name, max_messages, timeout_ms):
    """Consume typed OrderEvent messages."""
    try:
        messages = consume_order_events(
            service_url=service_url, topic=topic, subscription=subscription,
            consumer_name=consumer_name, max_messages=max_messages, timeout_ms=timeout_ms)
        _print_json({"status": "ok", "consumed": len(messages), "messages": messages})
    except Exception as exc:
        click.echo(f"consume-orders failed: {exc}", err=True)
        sys.exit(1)


@cli.command("capstone-produce")
@click.option("--service-url", default=lambda: load_settings().service_url)
@click.option("--topic", required=True)
@click.option("--count", default=50, type=int)
@click.option("--interval-ms", default=0, type=int)
@click.option("--key-space", default=8, type=int)
@click.option("--compression", default="lz4",
              type=click.Choice(["none", "lz4", "zlib", "zstd", "snappy"]))
@click.option("--no-batching", is_flag=True, default=False)
@click.option("--adaptive-window-size", default=500, type=int)
@click.option("--adaptive-min-messages", default=40, type=int)
@click.option("--adaptive-hot-threshold", default=0.20, type=float)
@click.option("--adaptive-max-shards", default=8, type=int)
@click.option("--guardrail-max-p99-latency-ms", default=200.0, type=float)
@click.option("--guardrail-max-backlog", default=1000, type=int)
@click.option("--guardrail-max-error-rate", default=0.05, type=float)
@click.option("--guardrail-soft-limit-ratio", default=0.8, type=float)
@click.option("--guardrail-type", default="threshold", type=click.Choice(["threshold", "pid"]))
@click.option("--snapshot-file", default=None)
@click.option("--record-file", default=None)
@click.option("--async", "use_async", is_flag=True, default=False, help="Use async send")
def cmd_capstone_produce(service_url, topic, count, interval_ms, key_space, compression,
                          no_batching, adaptive_window_size, adaptive_min_messages,
                          adaptive_hot_threshold, adaptive_max_shards,
                          guardrail_max_p99_latency_ms, guardrail_max_backlog,
                          guardrail_max_error_rate, guardrail_soft_limit_ratio,
                          guardrail_type, snapshot_file, record_file, use_async):
    """Produce with adaptive partitioning + SLO guardrail + flight recording."""
    try:
        partitioner = AdaptiveKeyPartitioner(
            window_size=adaptive_window_size,
            min_messages_for_adaptation=adaptive_min_messages,
            hot_key_threshold=adaptive_hot_threshold,
            max_shards=adaptive_max_shards,
        )
        targets = SLOTargets(
            max_p99_latency_ms=guardrail_max_p99_latency_ms,
            max_backlog=guardrail_max_backlog,
            max_error_rate=guardrail_max_error_rate,
        )
        if guardrail_type == "pid":
            guardrail = PIDGuardrailController(targets=targets, soft_limit_ratio=guardrail_soft_limit_ratio)
        else:
            guardrail = SLOGuardrailController(targets=targets, soft_limit_ratio=guardrail_soft_limit_ratio)

        snapshots = load_snapshot_sequence(snapshot_file) if snapshot_file else None
        recorder = FlightRecorder(record_file) if record_file else None

        result = produce_capstone_messages(
            service_url=service_url,
            topic=topic,
            count=count,
            interval_ms=interval_ms,
            key_space=key_space,
            compression=compression,
            batching_enabled=not no_batching,
            partitioner=partitioner,
            guardrail=guardrail,
            snapshots=snapshots,
            recorder=recorder,
        )
        if recorder is not None:
            recorder.close()

        payload: dict[str, Any] = {
            "status": "ok",
            "produced": result["produced_count"],
            "rejected": result["rejected_count"],
            "throttled": result["throttled_count"],
            "hot_keys": result["hot_keys"],
            "messages": result["produced"],
            "metrics": result.get("metrics", {}),
        }
        if record_file:
            payload["record_file"] = record_file
        _print_json(payload)
    except Exception as exc:
        click.echo(f"capstone-produce failed: {exc}", err=True)
        sys.exit(1)


@cli.command("flight-replay")
@click.option("--record-file", required=True)
@click.option("--speed", default=1.0, type=float)
@click.option("--max-events", default=None, type=int)
def cmd_flight_replay(record_file, speed, max_events):
    """Replay timeline from flight recorder."""
    try:
        events = replay_recording(
            path=record_file,
            options=ReplayOptions(speed=speed, max_events=max_events),
        )
        _print_json({"status": "ok", "record_file": record_file,
                      "replayed_events": len(events), "events": events})
    except (ValueError, FileNotFoundError) as exc:
        click.echo(f"flight-replay failed: {exc}", err=True)
        sys.exit(1)
    except Exception as exc:
        click.echo(f"flight-replay failed: {exc}", err=True)
        sys.exit(1)


@cli.command("schema-risk-scan")
@click.option("--old-schema", required=True)
@click.option("--new-schema", required=True)
@click.option("--registry", required=True)
@click.option("--output-json", default=None)
@click.option("--output-markdown", default=None)
@click.option("--registry-version", default=None, help="Filter consumers by schema version")
def cmd_schema_risk_scan(old_schema, new_schema, registry, output_json, output_markdown, registry_version):
    """Predict schema blast radius."""
    try:
        report = scan_schema_risk(
            old_schema_path=old_schema,
            new_schema_path=new_schema,
            registry_path=registry,
            registry_version=registry_version,
        )
        report_json = json.dumps(report.to_dict(), indent=2, sort_keys=True)
        _write_if_requested(output_json, report_json + "\n")
        _write_if_requested(output_markdown, render_schema_risk_markdown(report))
        click.echo(report_json)
    except Exception as exc:
        click.echo(f"schema-risk-scan failed: {exc}", err=True)
        sys.exit(1)


@cli.command("slo-guardrail-eval")
@click.option("--snapshot-file", required=True)
@click.option("--max-p99-latency-ms", default=200.0, type=float)
@click.option("--max-backlog", default=1000, type=int)
@click.option("--max-error-rate", default=0.05, type=float)
@click.option("--soft-limit-ratio", default=0.8, type=float)
def cmd_slo_guardrail_eval(snapshot_file, max_p99_latency_ms, max_backlog, max_error_rate, soft_limit_ratio):
    """Evaluate SLO guardrail decisions."""
    try:
        controller = SLOGuardrailController(
            targets=SLOTargets(
                max_p99_latency_ms=max_p99_latency_ms,
                max_backlog=max_backlog,
                max_error_rate=max_error_rate,
            ),
            soft_limit_ratio=soft_limit_ratio,
        )
        snapshots = load_snapshot_sequence(snapshot_file)
        decisions = [
            {
                "snapshot": {"p99_latency_ms": snap.p99_latency_ms, "backlog": snap.backlog,
                              "error_rate": snap.error_rate},
                "decision": controller.decide(snapshot=snap).__dict__,
            }
            for snap in snapshots
        ]
        _print_json({"status": "ok", "decisions": decisions})
    except Exception as exc:
        click.echo(f"slo-guardrail-eval failed: {exc}", err=True)
        sys.exit(1)


@cli.command("consume-dlt")
@click.option("--service-url", default=lambda: load_settings().service_url)
@click.option("--topic", required=True)
@click.option("--subscription", required=True)
@click.option("--consumer-name", default="pulsar-lab-dlt-consumer")
@click.option("--max-messages", default=10, type=int)
@click.option("--timeout-ms", default=5000, type=int)
@click.option("--dlt-topic", default=None)
@click.option("--max-redeliver-count", default=3, type=int)
def cmd_consume_dlt(service_url, topic, subscription, consumer_name, max_messages,
                    timeout_ms, dlt_topic, max_redeliver_count):
    """Consume with Dead Letter Topic support."""
    try:
        result = consume_with_dlt(
            service_url=service_url, topic=topic, subscription=subscription,
            consumer_name=consumer_name, max_messages=max_messages, timeout_ms=timeout_ms,
            dlt_topic=dlt_topic, max_redeliver_count=max_redeliver_count,
        )
        _print_json({"status": "ok", **result})
    except Exception as exc:
        click.echo(f"consume-dlt failed: {exc}", err=True)
        sys.exit(1)


@cli.command("consume-multi")
@click.option("--service-url", default=lambda: load_settings().service_url)
@click.option("--topics", required=True, multiple=True, help="Topics to consume from")
@click.option("--subscription", required=True)
@click.option("--consumer-name", default="pulsar-lab-multi-consumer")
@click.option("--consumer-type", default="shared",
              type=click.Choice(["exclusive", "shared", "failover", "key_shared"]))
@click.option("--max-messages", default=10, type=int)
@click.option("--timeout-ms", default=5000, type=int)
def cmd_consume_multi(service_url, topics, subscription, consumer_name, consumer_type,
                      max_messages, timeout_ms):
    """Consume from multiple topics."""
    try:
        messages = consume_multi_topic(
            service_url=service_url, topics=list(topics), subscription=subscription,
            consumer_name=consumer_name, consumer_type=consumer_type,
            max_messages=max_messages, timeout_ms=timeout_ms,
        )
        _print_json({"status": "ok", "consumed": len(messages), "messages": messages})
    except Exception as exc:
        click.echo(f"consume-multi failed: {exc}", err=True)
        sys.exit(1)


@cli.command("read")
@click.option("--service-url", default=lambda: load_settings().service_url)
@click.option("--topic", required=True)
@click.option("--start-message-id", default="earliest")
@click.option("--max-messages", default=10, type=int)
@click.option("--timeout-ms", default=5000, type=int)
def cmd_read(service_url, topic, start_message_id, max_messages, timeout_ms):
    """Read messages using the Reader API."""
    try:
        messages = read_from_message_id(
            service_url=service_url, topic=topic,
            start_message_id=start_message_id, max_messages=max_messages, timeout_ms=timeout_ms,
        )
        _print_json({"status": "ok", "read": len(messages), "messages": messages})
    except Exception as exc:
        click.echo(f"read failed: {exc}", err=True)
        sys.exit(1)


@cli.command("hot-key-watch")
@click.option("--record-file", required=True)
@click.option("--refresh-interval", default=1.0, type=float)
@click.option("--max-iterations", default=None, type=int)
def cmd_hot_key_watch(record_file, refresh_interval, max_iterations):
    """Live hot-key dashboard from flight recorder file."""
    watch_flight_file(path=record_file, refresh_interval=refresh_interval, max_iterations=max_iterations)


main = cli
