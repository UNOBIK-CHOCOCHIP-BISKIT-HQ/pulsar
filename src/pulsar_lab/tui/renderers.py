"""Rich-based output renderers for every pulsar-lab subcommand."""
from __future__ import annotations

import json
from typing import Any

from rich.console import Console
from rich.panel import Panel
from rich.syntax import Syntax
from rich.table import Table
from rich.tree import Tree

console = Console(stderr=False)
err_console = Console(stderr=True)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

_ACTION_COLOURS = {
    "allow": "bold green",
    "throttle": "bold yellow",
    "reject": "bold red",
    "unknown": "dim",
}

_CRIT_COLOURS = {
    "high": "bold red",
    "medium": "bold yellow",
    "low": "bold green",
}

_LEVEL_COLOURS = {
    "critical": "bold red",
    "high": "bold red",
    "medium": "bold yellow",
    "low": "bold green",
}

_SPARKLINE_CHARS = "▁▂▃▄▅▆▇█"
_BLOCK_CHARS = " ▏▎▍▌▋▊▉█"


def _bar(ratio: float, width: int = 20) -> str:
    """Return a unicode block bar of `width` chars representing 0..1 ratio."""
    filled = int(min(1.0, max(0.0, ratio)) * width)
    return "█" * filled + " " * (width - filled)


def _ratio_colour(ratio: float) -> str:
    if ratio >= 1.0:
        return "bold red"
    if ratio >= 0.8:
        return "bold yellow"
    return "bold green"


def _sparkline(values: list[float]) -> str:
    if not values:
        return ""
    mn = min(values)
    mx = max(values)
    span = mx - mn or 1
    chars = [_SPARKLINE_CHARS[int((v - mn) / span * (len(_SPARKLINE_CHARS) - 1))] for v in values]
    return "".join(chars)


def _payload_summary(payload: Any, max_len: int = 60) -> str:
    s = json.dumps(payload, separators=(",", ":")) if not isinstance(payload, str) else payload
    return s[:max_len] + "…" if len(s) > max_len else s


# ---------------------------------------------------------------------------
# A.5  Error / warning / success helpers
# ---------------------------------------------------------------------------

def error(msg: str) -> None:
    err_console.print(f"[bold red]✗[/] {msg}")


def warn(msg: str) -> None:
    err_console.print(f"[bold yellow]⚠[/] {msg}")


def success(msg: str) -> None:
    console.print(f"[bold green]✔[/] {msg}")


def banner(version: str, service_url: str) -> None:
    console.print(
        f"[dim]Pulsar Lab[/] [bold cyan]v{version}[/] [dim]·[/] [dim]{service_url}[/]",
        highlight=False,
    )


# ---------------------------------------------------------------------------
# A.3  Per-command pretty renderers
# ---------------------------------------------------------------------------

def render_bootstrap(data: dict[str, Any]) -> None:
    content = (
        f"[bold]Tenant:[/]     {data.get('tenant', '?')}\n"
        f"[bold]Namespace:[/]  {data.get('namespace', '?')}\n"
        f"[bold]Topic:[/]      [cyan]{data.get('topic', '?')}[/]\n"
        f"[bold]Partitions:[/] {data.get('partitions', '?')}"
    )
    console.print(Panel(content, title="[bold green]✔ Bootstrap complete[/]", border_style="green"))


def render_messages(data: dict[str, Any], title: str = "Messages") -> None:
    messages = data.get("messages", [])
    if not messages:
        console.print("[yellow]No messages returned.[/]")
        return

    table = Table(title=title, show_lines=False, header_style="bold cyan")
    first = messages[0]

    has_seq = "sequence" in (first.get("payload") or {})
    has_order = "order_id" in first
    has_topic = "topic" in first
    has_dlt = data.get("dlt_topic") is not None

    if has_seq or (not has_order):
        table.add_column("#", style="dim", width=5, justify="right")
    table.add_column("Message ID", style="dim", overflow="fold", max_width=30)
    table.add_column("Key", style="cyan")
    if has_topic:
        table.add_column("Topic", style="blue", max_width=40)
    if has_order:
        table.add_column("Order ID", style="cyan")
        table.add_column("Amount", justify="right")
        table.add_column("Currency")
    else:
        table.add_column("Payload", overflow="fold", max_width=60)
    if has_dlt:
        table.add_column("DLT Topic", style="red dim", max_width=30)

    for i, msg in enumerate(messages, 1):
        mid = str(msg.get("message_id", ""))[:28]
        key = str(msg.get("partition_key") or "")
        row: list[str] = []
        if has_seq or (not has_order):
            row.append(str(i))
        row.append(mid)
        row.append(key)
        if has_topic:
            row.append(str(msg.get("topic", ""))[-35:])
        if has_order:
            row.append(str(msg.get("order_id", "")))
            row.append(str(msg.get("amount", "")))
            row.append(str(msg.get("currency", "")))
        else:
            row.append(_payload_summary(msg.get("payload", {})))
        if has_dlt:
            row.append(str(data.get("dlt_topic", "")))
        table.add_row(*row)

    console.print(table)
    produced = data.get("produced") or data.get("consumed") or data.get("read")
    if produced is not None:
        console.print(f"  [bold green]{produced}[/] message(s) processed.")
    if has_dlt and data.get("dlt_topic"):
        console.print(f"  Dead-letter topic: [red]{data['dlt_topic']}[/]")


def render_capstone_produce(data: dict[str, Any]) -> None:
    metrics: dict[str, Any] = data.get("metrics", {})
    hot_keys_raw = data.get("hot_keys", [])
    produced = data.get("produced", 0)
    rejected = data.get("rejected", 0)
    throttled = data.get("throttled", 0)
    total = produced + rejected

    # ── Metrics panel ──────────────────────────────────────────────────────
    rej_pct = rejected / total * 100 if total else 0
    thr_pct = throttled / total * 100 if total else 0
    p99 = metrics.get("p99_latency_ms", 0)
    tput = metrics.get("throughput_msgs_s", 0)
    elapsed = metrics.get("elapsed_s", 0)

    metrics_lines = [
        f"[bold]Produced:[/]   [green]{produced}[/]  "
        f"[bold]Rejected:[/]  [red]{rejected}[/] ({rej_pct:.1f}%)  "
        f"[bold]Throttled:[/] [yellow]{throttled}[/] ({thr_pct:.1f}%)",
        f"[bold]p99 latency:[/] [cyan]{p99:.1f} ms[/]  "
        f"[bold]Throughput:[/] [cyan]{tput:.1f} msg/s[/]  "
        f"[bold]Elapsed:[/] [dim]{elapsed:.2f}s[/]",
    ]
    if data.get("record_file"):
        metrics_lines.append(f"[bold]Recording:[/] [dim]{data['record_file']}[/]")

    metrics_panel = Panel("\n".join(metrics_lines), title="[bold cyan]Session Metrics[/]",
                          border_style="cyan")

    # ── Hot-key bar chart ─────────────────────────────────────────────────
    normalized_hot_keys: list[tuple[str, float]] = []
    if isinstance(hot_keys_raw, list):
        for item in hot_keys_raw:
            if isinstance(item, dict):
                key = str(item.get("key", "unknown"))
                ratio = float(item.get("ratio", 0.0))
            else:
                key = str(item)
                ratio = 0.0
            normalized_hot_keys.append((key, ratio))

    if normalized_hot_keys:
        hk_table = Table(show_header=True, header_style="bold magenta", box=None)
        hk_table.add_column("Hot Key", style="magenta", min_width=30)
        hk_table.add_column("Ratio", justify="right", min_width=8)
        hk_table.add_column("Bar", min_width=22)
        for key, ratio in normalized_hot_keys[:10]:
            bar = f"[{_ratio_colour(ratio)}]{_bar(ratio, 20)}[/]"
            hk_table.add_row(key, f"{ratio:.4f}", bar)
        hk_panel = Panel(hk_table, title="[bold magenta]Hot Keys[/]", border_style="magenta")
    else:
        hk_panel = Panel("[dim]No hot keys detected.[/]", title="Hot Keys", border_style="dim")

    console.print(metrics_panel)
    console.print(hk_panel)


def render_slo_guardrail_eval(data: dict[str, Any]) -> None:
    decisions: list[dict[str, Any]] = data.get("decisions", [])
    if not decisions:
        console.print("[yellow]No decisions.[/]")
        return

    targets = data.get("targets", {})
    max_p99 = float(targets.get("max_p99_latency_ms", 0) or 0)
    max_backlog = float(targets.get("max_backlog", 0) or 0)
    max_err = float(targets.get("max_error_rate", 0) or 0)
    soft_limit_ratio = data.get("soft_limit_ratio", None)
    title = "SLO Guardrail Evaluation"
    if isinstance(soft_limit_ratio, (int, float)):
        title += f" (soft limit: {soft_limit_ratio:.2f})"

    table = Table(title=title, show_lines=True, header_style="bold cyan")
    table.add_column("#", justify="right", style="dim", width=4)
    table.add_column("Action", min_width=10)
    table.add_column("Reason", overflow="fold", max_width=40)
    table.add_column("p99 (ms)", justify="right")
    table.add_column("Backlog", justify="right")
    table.add_column("Err Rate", justify="right")
    table.add_column("Risk", justify="right")
    table.add_column("Latency", min_width=22)
    table.add_column("Backlog", min_width=22)
    table.add_column("Error", min_width=22)

    for i, item in enumerate(decisions, 1):
        snap = item.get("snapshot", {})
        dec = item.get("decision", {})
        action = str(dec.get("action", "unknown"))
        reason = str(dec.get("reason", ""))
        risk = float(dec.get("risk_index", 0))
        p99 = float(snap.get("p99_latency_ms", 0))
        bl = int(snap.get("backlog", 0))
        er = float(snap.get("error_rate", 0))

        # Compute true per-dimension SLO utilization ratios when targets are available.
        lat_ratio = (p99 / max_p99) if max_p99 > 0 else risk
        bl_ratio = (bl / max_backlog) if max_backlog > 0 else risk
        err_ratio = (er / max_err) if max_err > 0 else risk

        colour = _ACTION_COLOURS.get(action, "")
        bar_p99 = f"[{_ratio_colour(lat_ratio)}]{_bar(lat_ratio, 20)}[/]"
        bar_bl = f"[{_ratio_colour(bl_ratio)}]{_bar(bl_ratio, 20)}[/]"
        bar_er = f"[{_ratio_colour(err_ratio)}]{_bar(err_ratio, 20)}[/]"

        table.add_row(
            str(i),
            f"[{colour}]{action}[/]",
            reason,
            f"{p99:.1f}",
            str(bl),
            f"{er:.4f}",
            f"[{_ratio_colour(risk)}]{risk:.3f}[/]",
            bar_p99,
            bar_bl,
            bar_er,
        )

    console.print(table)


def render_schema_risk_scan(data: dict[str, Any]) -> None:
    change_set = data.get("change_set", {})
    consumers = data.get("impacted_consumers", [])
    score = data.get("summary_risk_score", 0)
    level = str(data.get("risk_level", "unknown"))
    level_colour = _LEVEL_COLOURS.get(level, "white")

    # ── Change-set diff table ─────────────────────────────────────────────
    diff_table = Table(title="Schema Change Set", show_lines=False, header_style="bold cyan")
    diff_table.add_column("Field", style="bold")
    diff_table.add_column("Change Type")
    diff_table.add_column("Notes", style="dim")

    for f in change_set.get("added_fields", []):
        diff_table.add_row(f, "[bold green]+ added[/]", "")
    for f in change_set.get("removed_fields", []):
        diff_table.add_row(f, "[bold red]- removed[/]", "")
    for f in change_set.get("type_changed_fields", []):
        diff_table.add_row(f, "[bold yellow]~ type-changed[/]", "")
    for f in change_set.get("required_removed", []):
        diff_table.add_row(f, "[yellow]required-removed[/]", "was required")
    for f in change_set.get("required_added", []):
        diff_table.add_row(f, "[yellow]required-added[/]", "now required")

    if not any([
        change_set.get("added_fields"), change_set.get("removed_fields"),
        change_set.get("type_changed_fields"),
    ]):
        diff_table.add_row("[dim]no changes[/]", "", "")

    # ── Consumer impact table ─────────────────────────────────────────────
    impact_table = Table(title="Downstream Blast Radius", show_lines=False, header_style="bold magenta")
    impact_table.add_column("Consumer", style="bold")
    impact_table.add_column("Criticality")
    impact_table.add_column("Risk Score", justify="right")
    impact_table.add_column("Impacted Fields", overflow="fold")

    sorted_consumers = sorted(consumers, key=lambda x: -x.get("risk_score", 0))
    for c in sorted_consumers:
        crit = str(c.get("criticality", "?"))
        crit_colour = _CRIT_COLOURS.get(crit, "white")
        fields = ", ".join(c.get("impacted_fields", [])) or "[dim]none[/]"
        rs = c.get("risk_score", 0)
        impact_table.add_row(
            str(c.get("consumer", "?")),
            f"[{crit_colour}]{crit}[/]",
            f"[{_ratio_colour(rs / 50)}]{rs}[/]",
            fields,
        )

    console.print(diff_table)
    console.print(impact_table)
    console.print(
        f"\n  Total risk score: [bold {level_colour}]{score}[/]  "
        f"Level: [bold {level_colour}]{level.upper()}[/]"
    )


def render_flight_replay(data: dict[str, Any]) -> None:
    events = data.get("events", [])
    if not events:
        console.print("[yellow]No events replayed.[/]")
        return

    _EVENT_ICONS = {
        "key.decision": "🔑",
        "guardrail.decision": "🛡️",
        "producer.sent": "📤",
        "consumer.received": "📥",
    }

    tree = Tree(f"[bold]Flight Replay[/] — [dim]{data.get('record_file', '')}[/]")
    for i, ev in enumerate(events):
        ev_type = str(ev.get("event_type", "event"))
        icon = _EVENT_ICONS.get(ev_type, "•")
        ts = str(ev.get("timestamp", ""))[:19]
        payload = ev.get("payload", {})
        node = tree.add(
            f"{icon} [bold cyan]{ev_type}[/] [dim]#{i + 1}[/]  [dim]{ts}[/]"
        )
        node.add(f"[dim]{_payload_summary(payload, 80)}[/]")

    console.print(tree)
    console.print(f"\n  [bold green]{data.get('replayed_events', 0)}[/] events replayed.")


def render_flight_replay_interactive(events: list[dict[str, Any]], record_file: str) -> None:
    """Step through events interactively, one at a time."""

    _EVENT_ICONS = {
        "key.decision": "🔑",
        "guardrail.decision": "🛡️",
        "producer.sent": "📤",
        "consumer.received": "📥",
    }

    auto_mode = False
    import time

    for i, ev in enumerate(events):
        ev_type = str(ev.get("event_type", "event"))
        icon = _EVENT_ICONS.get(ev_type, "•")
        ts = str(ev.get("timestamp", ""))[:23]
        payload = ev.get("payload", {})
        metadata = ev.get("metadata", {})

        payload_json = json.dumps({**payload, **metadata}, indent=2)
        syntax = Syntax(payload_json, "json", theme="monokai", line_numbers=False)

        panel = Panel(
            syntax,
            title=f"{icon} [bold cyan]{ev_type}[/]  "
                  f"[dim]#{i + 1}/{len(events)}[/]  [dim]{ts}[/]",
            subtitle=f"[dim]stream: {ev.get('stream', '')}[/]",
            border_style="cyan",
        )
        console.print(panel)

        if auto_mode:
            time.sleep(0.3)
            continue

        try:
            key = console.input(
                "[dim]  [n]ext · [a]uto · [q]uit → [/]"
            ).strip().lower()
        except (EOFError, KeyboardInterrupt):
            break

        if key == "q":
            break
        if key == "a":
            auto_mode = True


def render_status(data: dict[str, Any]) -> None:
    healthy = data.get("healthy", False)
    header_style = "bold green" if healthy else "bold red"
    icon = "✔" if healthy else "✗"

    tree = Tree(f"[{header_style}]{icon} Pulsar Cluster Status[/]")
    tree.add(f"[bold]Health:[/] [{'green' if healthy else 'red'}]{data.get('health', '?')}[/]")

    clusters = data.get("clusters", [])
    c_node = tree.add(f"[bold]Clusters[/] [dim]({len(clusters)})[/]")
    for cl in clusters:
        c_node.add(f"[cyan]{cl}[/]")

    tenants = data.get("tenants", [])
    t_node = tree.add(f"[bold]Tenants[/] [dim]({len(tenants)})[/]")
    for t in tenants:
        t_node.add(f"[cyan]{t}[/]")

    if data.get("topics"):
        tp_node = tree.add(f"[bold]Topics[/] [dim]({len(data['topics'])})[/]")
        for tp in data["topics"]:
            tp_node.add(f"[blue]{tp}[/]")

    if data.get("stats"):
        stats = data["stats"]
        s_node = tree.add("[bold]Topic Stats[/]")
        s_node.add(f"[bold]Backlog:[/] {stats.get('backlog', '?')}")
        s_node.add(f"[bold]Rate in:[/] {stats.get('msg_rate_in', '?'):.1f} msg/s")

    console.print(tree)


def render_doctor(checks: list[dict[str, Any]]) -> None:
    table = Table(title="Pulsar Lab Doctor", show_lines=False, header_style="bold cyan",
                  show_header=True)
    table.add_column("Check", style="bold", min_width=35)
    table.add_column("Status", min_width=6)
    table.add_column("Detail", overflow="fold")

    all_ok = True
    for check in checks:
        name = check.get("name", "?")
        status = check.get("status", "?")
        detail = check.get("detail", "")
        critical = check.get("critical", True)

        if status == "ok":
            icon = "[bold green]✔[/]"
        elif status == "warn":
            icon = "[bold yellow]⚠[/]"
        else:
            icon = "[bold red]✗[/]"
            if critical:
                all_ok = False

        table.add_row(name, icon, str(detail))

    console.print(table)
    if all_ok:
        console.print("\n[bold green]All critical checks passed.[/]")
    else:
        console.print("\n[bold red]One or more critical checks failed.[/]")


def render_config(cfg: dict[str, Any]) -> None:
    table = Table(title="Pulsar Lab Config", show_lines=False, header_style="bold cyan")
    table.add_column("Key", style="bold cyan", min_width=20)
    table.add_column("Value", style="white")

    for key, val in cfg.items():
        table.add_row(str(key), str(val))

    console.print(table)


def render_init_summary(cfg: dict[str, Any], config_path: str) -> None:
    lines = [f"[bold]{k}:[/] {v}" for k, v in cfg.items()]
    lines.append(f"\n[dim]Saved to:[/] [cyan]{config_path}[/]")
    console.print(Panel("\n".join(lines), title="[bold green]✔ Config saved[/]", border_style="green"))


# ---------------------------------------------------------------------------
# Unified dispatcher
# ---------------------------------------------------------------------------

def render_output(command: str, data: dict[str, Any], fmt: str) -> None:
    """Dispatch to JSON, quiet, or pretty renderer based on fmt."""
    if fmt == "json":
        print(json.dumps(data, indent=2, sort_keys=True))
    elif fmt == "quiet":
        pass
    else:
        _RENDERERS = {
            "bootstrap": render_bootstrap,
            "produce": lambda d: render_messages(d, title="Produced Messages"),
            "produce-orders": lambda d: render_messages(d, title="Produced Orders"),
            "consume": lambda d: render_messages(d, title="Consumed Messages"),
            "consume-orders": lambda d: render_messages(d, title="Consumed Orders"),
            "consume-dlt": lambda d: render_messages(d, title="DLT Messages"),
            "consume-multi": lambda d: render_messages(d, title="Multi-Topic Messages"),
            "read": lambda d: render_messages(d, title="Reader Messages"),
            "capstone-produce": render_capstone_produce,
            "slo-guardrail-eval": render_slo_guardrail_eval,
            "schema-risk-scan": render_schema_risk_scan,
            "flight-replay": render_flight_replay,
            "status": render_status,
        }
        renderer = _RENDERERS.get(command)
        if renderer:
            renderer(data)
        else:
            # Generic fallback: pretty-print JSON with syntax highlighting
            syntax = Syntax(json.dumps(data, indent=2, sort_keys=True), "json", theme="monokai")
            console.print(syntax)
