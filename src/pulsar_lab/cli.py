from __future__ import annotations

import json
import logging
import socket
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any, TypeVar

import click
import requests

from .admin import PulsarAdmin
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
from .capstone.slo_guardrail import PIDGuardrailController
from .config import DEFAULT_ADMIN_URL, DEFAULT_CLUSTER, DEFAULT_SERVICE_URL, load_settings, resolve_config_path
from .consumer import consume_json_messages, consume_multi_topic, consume_order_events, consume_with_dlt
from .dashboard import watch_flight_file
from .producer import (
    produce_capstone_messages,
    produce_json_messages,
    produce_json_messages_async,
    produce_order_events,
)
from .reader import read_from_message_id
from .showcase import serve_showcase
from .tui.examples import EXAMPLES
from .tui.renderers import (
    banner as render_banner,
)
from .tui.renderers import (
    console,
    render_config,
    render_doctor,
    render_flight_replay_interactive,
    render_init_summary,
    render_output,
    render_status,
)
from .tui.renderers import (
    error as render_error,
)
from .tui.renderers import (
    success as render_success,
)
from .tui.renderers import (
    warn as render_warn,
)

# ── Version ───────────────────────────────────────────────────────────────
_VERSION = "0.1.0"

FC = TypeVar("FC", bound=Callable[..., Any])

def _load_config_file() -> dict[str, Any]:
    p = resolve_config_path()
    if p.exists():
        try:
            payload = json.loads(p.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return {}
        if isinstance(payload, dict):
            return payload
    return {}


def _save_config_file(cfg: dict[str, Any]) -> Path:
    p = resolve_config_path()
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(cfg, indent=2) + "\n", encoding="utf-8")
    return p


def _write_if_requested(path: str | None, contents: str) -> None:
    if not path:
        return
    out_path = Path(path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(contents, encoding="utf-8")


# ── Output helpers ────────────────────────────────────────────────────────

def _get_fmt(ctx: click.Context) -> str:
    return ctx.obj.get("output", "json") if ctx.obj else "json"


def _render(ctx: click.Context, command: str, data: dict[str, Any]) -> None:
    render_output(command, data, _get_fmt(ctx))


def _print_example(name: str) -> None:
    example = EXAMPLES.get(name)
    if example:
        from rich.syntax import Syntax
        console.print(Syntax(example, "bash", theme="monokai"))
    else:
        click.echo(f"No example available for '{name}'")


def _example_callback(cmd_name: str):
    """Return an is_eager click callback that prints the example and exits."""

    def _cb(ctx: click.Context, _param: click.Parameter, value: bool) -> None:
        if not value or ctx.resilient_parsing:
            return
        _print_example(cmd_name)
        ctx.exit()

    return _cb


def _example_option(cmd_name: str) -> Callable[[FC], FC]:
    """Build a --example decorator for a command."""
    return click.option(
        "--example",
        is_flag=True,
        default=False,
        is_eager=True,
        expose_value=False,
        callback=_example_callback(cmd_name),
        help="Print a usage example and exit",
    )


# ── CLI group ─────────────────────────────────────────────────────────────

@click.group()
@click.option(
    "--log-level",
    default="INFO",
    type=click.Choice(["DEBUG", "INFO", "WARNING", "ERROR"], case_sensitive=False),
    help="Set logging level",
    envvar="PULSAR_LAB_LOG_LEVEL",
)
@click.option(
    "--output",
    "-o",
    default=None,
    type=click.Choice(["pretty", "json", "quiet"], case_sensitive=False),
    help="Output format (default: pretty when TTY, json otherwise)",
    envvar="PULSAR_LAB_OUTPUT",
)
@click.pass_context
def cli(ctx: click.Context, log_level: str, output: str | None) -> None:
    """End-to-end Apache Pulsar demo CLI in Python."""
    logging.basicConfig(level=getattr(logging, log_level.upper()))
    ctx.ensure_object(dict)
    if output is None:
        output = "pretty" if sys.stdout.isatty() else "json"
    ctx.obj["output"] = output
    if output == "pretty" and sys.stdout.isatty():
        settings = load_settings()
        render_banner(_VERSION, settings.service_url)


# ── bootstrap ─────────────────────────────────────────────────────────────

@_example_option("bootstrap")
@cli.command("bootstrap")
@click.option("--admin-url", default=lambda: load_settings().admin_url, show_default="$PULSAR_ADMIN_URL")
@click.option("--cluster", default=lambda: load_settings().cluster, show_default="$PULSAR_CLUSTER")
@click.option("--tenant", required=True)
@click.option("--namespace", required=True)
@click.option("--topic", required=True, help="Topic short name, e.g. orders")
@click.option("--partitions", default=4, type=int)
@click.pass_context
def cmd_bootstrap(ctx, admin_url, cluster, tenant, namespace, topic, partitions):
    """Create tenant/namespace/partitioned topic."""
    try:
        admin = PulsarAdmin(admin_url=admin_url, cluster=cluster)
        admin.healthcheck()
        result = admin.bootstrap(tenant=tenant, namespace=namespace, topic=topic, partitions=partitions)
    except Exception as exc:
        render_error(f"bootstrap failed: {exc}")
        sys.exit(1)
    _render(ctx, "bootstrap", {"status": "ok", "tenant": result.tenant,
                               "namespace": result.namespace, "topic": result.topic,
                               "partitions": result.partitions})


# ── clean ─────────────────────────────────────────────────────────────────

@cli.command("clean")
@click.option("--admin-url", default=lambda: load_settings().admin_url)
@click.option("--cluster", default=lambda: load_settings().cluster)
@click.option("--tenant", required=True)
@click.option("--namespace", required=True)
@click.option("--topic", required=True, help="Topic short name, e.g. orders")
@click.pass_context
def cmd_clean(ctx, admin_url, cluster, tenant, namespace, topic):
    """Clear all backlog and subscriptions from a topic."""
    try:
        admin = PulsarAdmin(admin_url=admin_url, cluster=cluster)
        cleared = admin.clear_topic_backlog(tenant=tenant, namespace=namespace, topic=topic)
    except Exception as exc:
        render_error(f"clean failed: {exc}")
        sys.exit(1)
    _render(ctx, "clean", {"status": "ok", "tenant": tenant,
                           "namespace": namespace, "topic": topic,
                           "subscriptions_cleared": cleared})


# ── produce ───────────────────────────────────────────────────────────────

@_example_option("produce")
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
@click.option("--dry-run", is_flag=True, default=False, help="Generate payloads without sending")
@click.pass_context
def cmd_produce(ctx, service_url, topic, count, interval_ms, key_space, compression,
                no_batching, use_async, dry_run):
    """Produce JSON messages."""
    if dry_run:
        _dry_run_produce(count=count, key_space=key_space)
        return
    try:
        fn = produce_json_messages_async if use_async else produce_json_messages
        messages = fn(
            service_url=service_url, topic=topic, count=count, interval_ms=interval_ms,
            key_space=key_space, compression=compression, batching_enabled=not no_batching,
        )
        _render(ctx, "produce", {"status": "ok", "produced": len(messages), "messages": messages})
    except Exception as exc:
        render_error(f"produce failed: {exc}")
        sys.exit(1)


# ── consume ───────────────────────────────────────────────────────────────

@_example_option("consume")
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
@click.pass_context
def cmd_consume(ctx, service_url, topic, subscription, consumer_name, consumer_type,
                initial_position, max_messages, timeout_ms, retry):
    """Consume JSON messages."""
    try:
        messages = consume_json_messages(
            service_url=service_url, topic=topic, subscription=subscription,
            consumer_name=consumer_name, consumer_type=consumer_type,
            initial_position=initial_position, max_messages=max_messages,
            timeout_ms=timeout_ms, retry_enable=retry,
        )
        _render(ctx, "consume", {"status": "ok", "consumed": len(messages), "messages": messages})
    except Exception as exc:
        render_error(f"consume failed: {exc}")
        sys.exit(1)


# ── produce-orders ────────────────────────────────────────────────────────

@_example_option("produce-orders")
@cli.command("produce-orders")
@click.option("--service-url", default=lambda: load_settings().service_url)
@click.option("--topic", required=True)
@click.option("--count", default=10, type=int)
@click.option("--interval-ms", default=0, type=int)
@click.option("--dry-run", is_flag=True, default=False, help="Generate payloads without sending")
@click.pass_context
def cmd_produce_orders(ctx, service_url, topic, count, interval_ms, dry_run):
    """Produce typed OrderEvent messages."""
    if dry_run:
        _dry_run_produce(count=count, key_space=1, prefix="order")
        return
    try:
        messages = produce_order_events(
            service_url=service_url, topic=topic, count=count, interval_ms=interval_ms)
        _render(ctx, "produce-orders", {"status": "ok", "produced": len(messages), "messages": messages})
    except Exception as exc:
        render_error(f"produce-orders failed: {exc}")
        sys.exit(1)


# ── consume-orders ────────────────────────────────────────────────────────

@_example_option("consume-orders")
@cli.command("consume-orders")
@click.option("--service-url", default=lambda: load_settings().service_url)
@click.option("--topic", required=True)
@click.option("--subscription", required=True)
@click.option("--consumer-name", default="pulsar-lab-order-consumer")
@click.option("--max-messages", default=10, type=int)
@click.option("--timeout-ms", default=5000, type=int)
@click.pass_context
def cmd_consume_orders(ctx, service_url, topic, subscription, consumer_name,
                       max_messages, timeout_ms):
    """Consume typed OrderEvent messages."""
    try:
        messages = consume_order_events(
            service_url=service_url, topic=topic, subscription=subscription,
            consumer_name=consumer_name, max_messages=max_messages, timeout_ms=timeout_ms)
        _render(ctx, "consume-orders", {"status": "ok", "consumed": len(messages), "messages": messages})
    except Exception as exc:
        render_error(f"consume-orders failed: {exc}")
        sys.exit(1)


# ── capstone-produce ──────────────────────────────────────────────────────

@_example_option("capstone-produce")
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
@click.option("--dry-run", is_flag=True, default=False, help="Generate payloads without sending")
@click.pass_context
def cmd_capstone_produce(ctx, service_url, topic, count, interval_ms, key_space, compression,
                          no_batching, adaptive_window_size, adaptive_min_messages,
                          adaptive_hot_threshold, adaptive_max_shards,
                          guardrail_max_p99_latency_ms, guardrail_max_backlog,
                          guardrail_max_error_rate, guardrail_soft_limit_ratio,
                          guardrail_type, snapshot_file, record_file, use_async, dry_run):
    """Produce with adaptive partitioning + SLO guardrail + flight recording."""
    if dry_run:
        _dry_run_produce(count=count, key_space=key_space)
        return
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

        try:
            result = produce_capstone_messages(
                service_url=service_url, topic=topic, count=count, interval_ms=interval_ms,
                key_space=key_space, compression=compression, batching_enabled=not no_batching,
                partitioner=partitioner, guardrail=guardrail, snapshots=snapshots, recorder=recorder,
            )
        finally:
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
        _render(ctx, "capstone-produce", payload)
    except Exception as exc:
        render_error(f"capstone-produce failed: {exc}")
        sys.exit(1)


# ── flight-replay ─────────────────────────────────────────────────────────

@_example_option("flight-replay")
@cli.command("flight-replay")
@click.option("--record-file", required=True)
@click.option("--speed", default=1.0, type=float)
@click.option("--max-events", default=None, type=int)
@click.option("--interactive", is_flag=True, default=False,
              help="Step through events one at a time")
@click.pass_context
def cmd_flight_replay(ctx, record_file, speed, max_events, interactive):
    """Replay timeline from flight recorder."""
    try:
        events = replay_recording(
            path=record_file,
            options=ReplayOptions(speed=speed, max_events=max_events),
        )
    except (ValueError, FileNotFoundError) as exc:
        render_error(f"flight-replay failed: {exc}")
        sys.exit(1)
    except Exception as exc:
        render_error(f"flight-replay failed: {exc}")
        sys.exit(1)

    if interactive and _get_fmt(ctx) == "pretty":
        render_flight_replay_interactive(events, record_file)
    else:
        _render(ctx, "flight-replay", {"status": "ok", "record_file": record_file,
                                        "replayed_events": len(events), "events": events})


# ── schema-risk-scan ──────────────────────────────────────────────────────

@_example_option("schema-risk-scan")
@cli.command("schema-risk-scan")
@click.option("--old-schema", required=True)
@click.option("--new-schema", required=True)
@click.option("--registry", required=True)
@click.option("--output-json", default=None)
@click.option("--output-markdown", default=None)
@click.option("--registry-version", default=None, help="Filter consumers by schema version")
@click.pass_context
def cmd_schema_risk_scan(ctx, old_schema, new_schema, registry, output_json, output_markdown,
                          registry_version):
    """Predict schema blast radius."""
    try:
        report = scan_schema_risk(
            old_schema_path=old_schema, new_schema_path=new_schema,
            registry_path=registry, registry_version=registry_version,
        )
        report_json = json.dumps(report.to_dict(), indent=2, sort_keys=True)
        _write_if_requested(output_json, report_json + "\n")
        _write_if_requested(output_markdown, render_schema_risk_markdown(report))
        _render(ctx, "schema-risk-scan", report.to_dict())
    except Exception as exc:
        render_error(f"schema-risk-scan failed: {exc}")
        sys.exit(1)


# ── slo-guardrail-eval ────────────────────────────────────────────────────

@_example_option("slo-guardrail-eval")
@cli.command("slo-guardrail-eval")
@click.option("--snapshot-file", required=True)
@click.option("--max-p99-latency-ms", default=200.0, type=float)
@click.option("--max-backlog", default=1000, type=int)
@click.option("--max-error-rate", default=0.05, type=float)
@click.option("--soft-limit-ratio", default=0.8, type=float)
@click.pass_context
def cmd_slo_guardrail_eval(ctx, snapshot_file, max_p99_latency_ms, max_backlog,
                           max_error_rate, soft_limit_ratio):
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
        _render(
            ctx,
            "slo-guardrail-eval",
            {
                "status": "ok",
                "targets": {
                    "max_p99_latency_ms": max_p99_latency_ms,
                    "max_backlog": max_backlog,
                    "max_error_rate": max_error_rate,
                },
                "soft_limit_ratio": soft_limit_ratio,
                "decisions": decisions,
            },
        )
    except Exception as exc:
        render_error(f"slo-guardrail-eval failed: {exc}")
        sys.exit(1)


# ── consume-dlt ───────────────────────────────────────────────────────────

@_example_option("consume-dlt")
@cli.command("consume-dlt")
@click.option("--service-url", default=lambda: load_settings().service_url)
@click.option("--topic", required=True)
@click.option("--subscription", required=True)
@click.option("--consumer-name", default="pulsar-lab-dlt-consumer")
@click.option("--max-messages", default=10, type=int)
@click.option("--timeout-ms", default=5000, type=int)
@click.option("--dlt-topic", default=None)
@click.option("--max-redeliver-count", default=3, type=int)
@click.pass_context
def cmd_consume_dlt(ctx, service_url, topic, subscription, consumer_name, max_messages,
                    timeout_ms, dlt_topic, max_redeliver_count):
    """Consume with Dead Letter Topic support."""
    try:
        result = consume_with_dlt(
            service_url=service_url, topic=topic, subscription=subscription,
            consumer_name=consumer_name, max_messages=max_messages, timeout_ms=timeout_ms,
            dlt_topic=dlt_topic, max_redeliver_count=max_redeliver_count,
        )
        _render(ctx, "consume-dlt", {"status": "ok", **result})
    except Exception as exc:
        render_error(f"consume-dlt failed: {exc}")
        sys.exit(1)


# ── consume-multi ─────────────────────────────────────────────────────────

@_example_option("consume-multi")
@cli.command("consume-multi")
@click.option("--service-url", default=lambda: load_settings().service_url)
@click.option("--topics", required=True, multiple=True, help="Topics to consume from")
@click.option("--subscription", required=True)
@click.option("--consumer-name", default="pulsar-lab-multi-consumer")
@click.option("--consumer-type", default="shared",
              type=click.Choice(["exclusive", "shared", "failover", "key_shared"]))
@click.option("--max-messages", default=10, type=int)
@click.option("--timeout-ms", default=5000, type=int)
@click.pass_context
def cmd_consume_multi(ctx, service_url, topics, subscription, consumer_name, consumer_type,
                      max_messages, timeout_ms):
    """Consume from multiple topics."""
    try:
        messages = consume_multi_topic(
            service_url=service_url, topics=list(topics), subscription=subscription,
            consumer_name=consumer_name, consumer_type=consumer_type,
            max_messages=max_messages, timeout_ms=timeout_ms,
        )
        _render(ctx, "consume-multi", {"status": "ok", "consumed": len(messages), "messages": messages})
    except Exception as exc:
        render_error(f"consume-multi failed: {exc}")
        sys.exit(1)


# ── dlq-inspect ───────────────────────────────────────────────────────────

@cli.command("dlq-inspect")
@click.option("--service-url", default=lambda: load_settings().service_url)
@click.option("--topic", required=True, help="Base topic or DLT topic name")
@click.option("--max-messages", default=10, type=int)
@click.option("--timeout-ms", default=5000, type=int)
@click.pass_context
def cmd_dlq_inspect(ctx, service_url, topic, max_messages, timeout_ms):
    """Safely peek at failed messages in a Dead Letter Topic."""
    dlt_topic = f"{topic}-DLT" if not topic.endswith("-DLT") else topic
    try:
        messages = read_from_message_id(
            service_url=service_url, topic=dlt_topic,
            start_message_id="earliest", max_messages=max_messages, timeout_ms=timeout_ms,
        )
        _render(ctx, "dlq-inspect", {"status": "ok", "dlt_topic": dlt_topic, "inspected": len(messages), "messages": messages})
    except Exception as exc:
        render_error(f"dlq-inspect failed: {exc}")
        sys.exit(1)


# ── read ──────────────────────────────────────────────────────────────────

@_example_option("read")
@cli.command("read")
@click.option("--service-url", default=lambda: load_settings().service_url)
@click.option("--topic", required=True)
@click.option(
    "--start-message-id",
    default="earliest",
    help="earliest|latest or ledger:entry:partition[:batch] or base64 serialized MessageId",
)
@click.option("--max-messages", default=10, type=int)
@click.option("--timeout-ms", default=5000, type=int)
@click.pass_context
def cmd_read(ctx, service_url, topic, start_message_id, max_messages, timeout_ms):
    """Read messages using the Reader API."""
    try:
        messages = read_from_message_id(
            service_url=service_url, topic=topic,
            start_message_id=start_message_id, max_messages=max_messages, timeout_ms=timeout_ms,
        )
        _render(ctx, "read", {"status": "ok", "read": len(messages), "messages": messages})
    except Exception as exc:
        render_error(f"read failed: {exc}")
        sys.exit(1)


# ── hot-key-watch ─────────────────────────────────────────────────────────

@_example_option("hot-key-watch")
@cli.command("hot-key-watch")
@click.option("--record-file", required=True)
@click.option("--refresh-interval", default=1.0, type=float)
@click.option("--max-iterations", default=None, type=int)
@click.option("--tail", default=None, type=int, help="Seed from last N lines only")
@click.option("--filter-stream", default=None, help="Only show a specific event stream")
def cmd_hot_key_watch(record_file, refresh_interval, max_iterations, tail, filter_stream):
    """Live hot-key dashboard from flight recorder file."""
    watch_flight_file(
        path=record_file,
        refresh_interval=refresh_interval,
        max_iterations=max_iterations,
        tail=tail,
        filter_stream=filter_stream,
    )


# ── status ────────────────────────────────────────────────────────────────

@_example_option("status")
@cli.command("status")
@click.option("--admin-url", default=lambda: load_settings().admin_url)
@click.option("--namespace", default=None, help="List topics for this namespace (tenant/ns)")
@click.option("--topic", default=None, help="Fetch stats for this topic")
@click.pass_context
def cmd_status(ctx, admin_url, namespace, topic):
    """Check broker health, clusters, and tenants."""

    result: dict[str, Any] = {"admin_url": admin_url}
    healthy = False

    try:
        r = requests.get(f"{admin_url}/admin/v2/brokers/health", timeout=5)
        healthy = r.status_code == 200
        result["health"] = r.text.strip() if r.status_code == 200 else f"HTTP {r.status_code}"
    except Exception as exc:
        result["health"] = f"unreachable: {exc}"

    result["healthy"] = healthy

    try:
        clusters_r = requests.get(f"{admin_url}/admin/v2/clusters", timeout=5)
        result["clusters"] = clusters_r.json() if clusters_r.ok else []
    except Exception:
        result["clusters"] = []

    try:
        tenants_r = requests.get(f"{admin_url}/admin/v2/tenants", timeout=5)
        result["tenants"] = tenants_r.json() if tenants_r.ok else []
    except Exception:
        result["tenants"] = []

    if namespace:
        try:
            tp_r = requests.get(f"{admin_url}/admin/v2/persistent/{namespace}", timeout=5)
            result["topics"] = tp_r.json() if tp_r.ok else []
        except Exception:
            result["topics"] = []

    if topic:
        try:
            stats_r = requests.get(
                f"{admin_url}/admin/v2/persistent/{topic}/stats", timeout=5)
            if stats_r.ok:
                s = stats_r.json()
                result["stats"] = {
                    "backlog": s.get("backlogSize", "?"),
                    "msg_rate_in": s.get("msgRateIn", 0),
                }
        except Exception:
            pass

    fmt = _get_fmt(ctx)
    if fmt == "pretty":
        render_status(result)
    else:
        render_output("status", result, fmt)

    if not healthy:
        sys.exit(1)


# ── doctor ────────────────────────────────────────────────────────────────

@_example_option("doctor")
@cli.command("doctor")
@click.pass_context
def cmd_doctor(ctx):
    """Run environment diagnostics."""

    import importlib.metadata

    checks: list[dict[str, Any]] = []
    all_critical_ok = True

    def _check(name: str, status: str, detail: str = "", critical: bool = True) -> None:
        checks.append({"name": name, "status": status, "detail": detail, "critical": critical})
        nonlocal all_critical_ok
        if status == "fail" and critical:
            all_critical_ok = False

    # Python version
    v = sys.version_info
    if v >= (3, 10):
        _check("Python >= 3.10", "ok", f"{v.major}.{v.minor}.{v.micro}")
    else:
        _check("Python >= 3.10", "fail", f"{v.major}.{v.minor}.{v.micro}")

    # Package versions
    for pkg in ["pulsar-client", "click", "rich", "requests"]:
        try:
            ver = importlib.metadata.version(pkg)
            _check(f"Package: {pkg}", "ok", ver, critical=(pkg == "pulsar-client"))
        except importlib.metadata.PackageNotFoundError:
            _check(f"Package: {pkg}", "fail" if pkg == "pulsar-client" else "warn", "not installed",
                   critical=(pkg == "pulsar-client"))

    # Configuration (Env vars + file)
    settings = load_settings()
    _check("Config: Service URL", "ok", settings.service_url, critical=False)
    _check("Config: Admin URL", "ok", settings.admin_url, critical=False)

    # Docker running
    try:
        result = subprocess.run(
            ["docker", "info", "--format", "{{.ServerVersion}}"],
            capture_output=True, text=True, timeout=5,
        )
        if result.returncode == 0:
            _check("Docker running", "ok", result.stdout.strip(), critical=False)
        else:
            _check("Docker running", "warn", "docker info failed", critical=False)
    except (FileNotFoundError, subprocess.TimeoutExpired):
        _check("Docker running", "warn", "docker not found", critical=False)

    # Broker TCP connectivity
    host = settings.service_url.replace("pulsar://", "").replace("pulsar+ssl://", "")
    host_parts = host.split(":")
    broker_host = host_parts[0]
    broker_port = int(host_parts[1]) if len(host_parts) > 1 else 6650
    try:
        with socket.create_connection((broker_host, broker_port), timeout=2):
            _check(f"Broker TCP {broker_host}:{broker_port}", "ok", "reachable")
    except OSError as exc:
        _check(f"Broker TCP {broker_host}:{broker_port}", "fail", str(exc))

    # Admin API
    try:
        r = requests.get(f"{settings.admin_url}/admin/v2/clusters", timeout=3)
        if r.ok:
            _check("Admin API reachable", "ok", settings.admin_url)
        else:
            _check("Admin API reachable", "fail", f"HTTP {r.status_code}")
    except Exception as exc:
        _check("Admin API reachable", "fail", str(exc))

    fmt = _get_fmt(ctx)
    if fmt == "pretty":
        render_doctor(checks)
    else:
        render_output("doctor", {"checks": checks}, fmt)

    if not all_critical_ok:
        sys.exit(1)


# ── showcase ────────────────────────────────────────────────────────────────

@_example_option("showcase")
@cli.command("showcase")
@click.option("--host", default="127.0.0.1", show_default=True)
@click.option("--port", default=8765, type=int, show_default=True)
@click.option("--tenant", default="acme", show_default=True)
@click.option("--namespace", default="retail", show_default=True)
@click.option("--topic", default="orders", show_default=True)
@click.option("--session-root", default="artifacts/showcase", show_default=True)
@click.option("--open-browser/--no-open-browser", default=False, show_default=True)
@click.option("--dry-run", is_flag=True, default=False, help="Print resolved showcase config and exit")
@click.pass_context
def cmd_showcase(
    ctx,
    host,
    port,
    tenant,
    namespace,
    topic,
    session_root,
    open_browser,
    dry_run,
):
    """Launch lightweight web UI for the full capstone showcase flow."""
    settings = load_settings()
    payload = {
        "status": "ok",
        "host": host,
        "port": port,
        "tenant": tenant,
        "namespace": namespace,
        "topic": topic,
        "session_root": str(Path(session_root).resolve()),
        "service_url": settings.service_url,
        "admin_url": settings.admin_url,
        "entrypoint": f"http://{host}:{port}",
    }
    if dry_run:
        _render(ctx, "showcase", payload)
        return

    _render(ctx, "showcase", payload)
    serve_showcase(
        host=host,
        port=port,
        repo_root=Path.cwd(),
        session_root=Path(session_root),
        tenant=tenant,
        namespace=namespace,
        topic=topic,
        service_url=settings.service_url,
        admin_url=settings.admin_url,
        open_browser=open_browser,
    )


# ── init ──────────────────────────────────────────────────────────────────

@cli.command("init")
@click.option("--force", is_flag=True, default=False, help="Overwrite existing config")
def cmd_init(force):
    """Interactive setup wizard — write configs/settings.json."""
    existing = _load_config_file()
    config_path = resolve_config_path()

    if existing and not force:
        console.print(f"[yellow]Config already exists at [cyan]{config_path}[/][/]")
        console.print("  Run with [bold]--force[/] to overwrite, or use [bold]pulsar-lab config set[/].")
        return

    service_url = click.prompt(
        "Pulsar service URL",
        default=existing.get("service_url", DEFAULT_SERVICE_URL),
    )
    admin_url = click.prompt(
        "Pulsar admin URL",
        default=existing.get("admin_url", DEFAULT_ADMIN_URL),
    )
    cluster = click.prompt(
        "Cluster name",
        default=existing.get("cluster", DEFAULT_CLUSTER),
    )

    cfg = {"service_url": service_url, "admin_url": admin_url, "cluster": cluster}
    saved_path = _save_config_file(cfg)
    render_init_summary(cfg, str(saved_path))


# ── config subgroup ───────────────────────────────────────────────────────

@cli.group("config")
def cmd_config_group():
    """Manage pulsar-lab configuration."""


@cmd_config_group.command("show")
@click.pass_context
def cmd_config_show(ctx):
    """Show current configuration."""
    settings = load_settings()
    cfg = {
        "service_url": settings.service_url,
        "admin_url": settings.admin_url,
        "cluster": settings.cluster,
    }
    file_cfg = _load_config_file()
    if file_cfg:
        cfg["config_file"] = str(resolve_config_path())
    fmt = _get_fmt(ctx)
    if fmt == "pretty":
        render_config(cfg)
    else:
        render_output("config", cfg, fmt)


@cmd_config_group.command("set")
@click.argument("assignment")  # KEY=VALUE
def cmd_config_set(assignment):
    """Set a config key.  Usage: pulsar-lab config set service_url=pulsar://..."""
    if "=" not in assignment:
        render_error("Expected KEY=VALUE format")
        sys.exit(1)
    key, _, value = assignment.partition("=")
    key = key.strip()
    valid_keys = {"service_url", "admin_url", "cluster"}
    if key not in valid_keys:
        render_warn(f"Unknown key '{key}'. Valid keys: {', '.join(sorted(valid_keys))}")
    cfg = _load_config_file()
    cfg[key] = value.strip()
    path = _save_config_file(cfg)
    render_success(f"Set {key}={value!r}  (saved to {path})")


@cmd_config_group.command("reset")
@click.option("--yes", is_flag=True, default=False)
def cmd_config_reset(yes):
    """Reset config to defaults."""
    if not yes:
        click.confirm("Reset config to defaults?", abort=True)
    defaults = {
        "service_url": DEFAULT_SERVICE_URL,
        "admin_url": DEFAULT_ADMIN_URL,
        "cluster": DEFAULT_CLUSTER,
    }
    path = _save_config_file(defaults)
    render_success(f"Config reset to defaults (saved to {path})")


# ── completion ────────────────────────────────────────────────────────────

@cli.command("completion")
@click.argument("shell", type=click.Choice(["bash", "zsh", "fish"]))
def cmd_completion(shell):
    """Generate shell completion script.

    Usage:
        eval $(pulsar-lab completion bash)
        pulsar-lab completion zsh > ~/.zsh/completions/_pulsar-lab
    """
    import os
    # Use click's built-in shell completion machinery
    completion_env = f"source_{shell}" if shell in ("bash", "zsh") else "source_fish"
    env_var = "_PULSAR_LAB_COMPLETE"
    import subprocess as sp
    result = sp.run(
        ["pulsar-lab"],
        env={**os.environ, env_var: completion_env},
        capture_output=True, text=True,
    )
    click.echo(result.stdout, nl=False)


# ── Dry-run helper ────────────────────────────────────────────────────────

def _dry_run_produce(count: int, key_space: int, prefix: str = "customer") -> None:
    import random
    from datetime import datetime, timezone
    from uuid import uuid4

    console.print("[bold yellow]DRY RUN[/] — payloads that would be sent:\n")
    for i in range(1, count + 1):
        key = f"{prefix}-{i % key_space}"
        payload = {
            "event_id": str(uuid4()),
            "sequence": i,
            "event_type": "order.created",
            "amount": round(random.uniform(10.0, 400.0), 2),
            "created_at": datetime.now(timezone.utc).isoformat(),
            "partition_key": key,
        }
        from rich.syntax import Syntax
        console.print(Syntax(json.dumps(payload, indent=2), "json", theme="monokai"))
    console.print(f"\n[bold green]{count}[/] message(s) would be sent.")


main = cli


if __name__ == "__main__":
    main()
