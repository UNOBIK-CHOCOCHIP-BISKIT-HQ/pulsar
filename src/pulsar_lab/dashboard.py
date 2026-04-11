from __future__ import annotations

import json
import time
from pathlib import Path

from rich.console import Console
from rich.layout import Layout
from rich.live import Live
from rich.panel import Panel
from rich.table import Table

console = Console()

_SPARKLINE_CHARS = "▁▂▃▄▅▆▇█"


def _sparkline(values: list[float]) -> str:
    if not values:
        return ""
    mn = min(values)
    mx = max(values)
    span = mx - mn or 1
    return "".join(
        _SPARKLINE_CHARS[int((v - mn) / span * (len(_SPARKLINE_CHARS) - 1))]
        for v in values
    )


def _ratio_colour(ratio: float) -> str:
    if ratio >= 1.0:
        return "bold red"
    if ratio >= 0.8:
        return "yellow"
    return "green"


def _bar(ratio: float, width: int = 20) -> str:
    filled = int(min(1.0, max(0.0, ratio)) * width)
    return "█" * filled + " " * (width - filled)


def _build_layout(
    key_ratios: dict[str, list[float]],
    action_counts: dict[str, int],
    timeline: list[dict],
    path: str,
    filter_stream: str | None,
) -> Layout:
    # ── Hot-key table ─────────────────────────────────────────────────────
    hk_table = Table(
        show_header=True,
        header_style="bold cyan",
        box=None,
        padding=(0, 1),
        title="[bold cyan]Hot-Key Ratios[/]",
    )
    hk_table.add_column("Key", style="cyan", min_width=24)
    hk_table.add_column("Avg Ratio", justify="right", min_width=10)
    hk_table.add_column("Bar", min_width=22)
    hk_table.add_column("Spark", min_width=10)

    if key_ratios:
        avg_ratios = {k: sum(v) / len(v) for k, v in key_ratios.items()}
        top_keys = sorted(avg_ratios.items(), key=lambda x: x[1], reverse=True)[:12]
        for key, ratio in top_keys:
            colour = _ratio_colour(ratio)
            bar = f"[{colour}]{_bar(ratio, 20)}[/]"
            spark = _sparkline(key_ratios[key][-20:])
            hk_table.add_row(key, f"{ratio:.4f}", bar, spark)
    else:
        hk_table.add_row("[dim]—[/]", "[dim]no data[/]", "", "")

    # ── SLO decision table ────────────────────────────────────────────────
    _ACTION_COLOURS = {"allow": "green", "throttle": "yellow", "reject": "bold red"}

    slo_table = Table(
        show_header=True,
        header_style="bold magenta",
        box=None,
        padding=(0, 1),
        title="[bold magenta]SLO Decisions[/]",
    )
    slo_table.add_column("Action", min_width=10)
    slo_table.add_column("Count", justify="right", min_width=8)
    slo_table.add_column("Pct", justify="right", min_width=8)

    total_decisions = sum(action_counts.values()) or 1
    for action, count in sorted(action_counts.items()):
        colour = _ACTION_COLOURS.get(action, "white")
        pct = count / total_decisions * 100
        slo_table.add_row(f"[{colour}]{action}[/]", str(count), f"{pct:.1f}%")
    if not action_counts:
        slo_table.add_row("[dim]—[/]", "[dim]no data[/]", "")

    # ── Timeline panel ────────────────────────────────────────────────────
    _EVENT_ICONS = {
        "key.decision": "🔑",
        "guardrail.decision": "🛡️",
        "producer.sent": "📤",
        "consumer.received": "📥",
    }
    timeline_lines: list[str] = []
    for ev in timeline[-5:]:
        ev_type = str(ev.get("event_type", "?"))
        icon = _EVENT_ICONS.get(ev_type, "•")
        ts = str(ev.get("timestamp", ""))[:19]
        payload = ev.get("payload", {})
        snippet = json.dumps(payload, separators=(",", ":"))[:60]
        timeline_lines.append(f"{icon} [bold]{ev_type}[/]  [dim]{ts}[/]  [dim]{snippet}[/]")

    if not timeline_lines:
        timeline_lines = ["[dim]Waiting for events…[/]"]

    # ── Assemble layout ───────────────────────────────────────────────────
    layout = Layout()
    layout.split_column(
        Layout(name="top", size=16),
        Layout(name="bottom"),
    )
    layout["top"].split_row(
        Layout(Panel(hk_table, border_style="cyan"), name="keys"),
        Layout(Panel(slo_table, border_style="magenta"), name="slo"),
    )
    layout["bottom"].update(
        Panel(
            "\n".join(timeline_lines),
            title=f"[bold]Session Timeline[/] — [dim]{path}[/]",
            border_style="dim",
        )
    )
    return layout


def _read_file_incremental(
    file_path: Path,
    cursor: int,
    filter_stream: str | None,
) -> tuple[list[dict], int]:
    """Return new events parsed since `cursor` byte offset, and the new cursor."""
    new_events: list[dict] = []
    if not file_path.exists():
        return new_events, cursor
    with file_path.open("r", encoding="utf-8") as fh:
        fh.seek(cursor)
        for raw in fh:
            raw = raw.strip()
            if not raw:
                continue
            try:
                ev = json.loads(raw)
            except json.JSONDecodeError:
                continue
            if filter_stream and ev.get("stream") != filter_stream:
                continue
            new_events.append(ev)
        cursor = fh.tell()
    return new_events, cursor


def _accumulate(
    ev: dict,
    key_ratios: dict[str, list[float]],
    action_counts: dict[str, int],
    timeline: list[dict],
) -> None:
    ev_type = ev.get("event_type", "")
    if ev_type == "key.decision":
        meta = ev.get("metadata", {})
        payload = ev.get("payload", {})
        key = payload.get("base_key", "unknown")
        hot_ratio = float(meta.get("hot_ratio", 0.0))
        key_ratios.setdefault(key, []).append(hot_ratio)
    elif ev_type == "guardrail.decision":
        action = ev.get("payload", {}).get("action", "unknown")
        action_counts[action] = action_counts.get(action, 0) + 1
    timeline.append(ev)


def watch_flight_file(
    path: str,
    refresh_interval: float = 1.0,
    max_iterations: int | None = None,
    tail: int | None = None,
    filter_stream: str | None = None,
) -> None:
    """Live dashboard backed by a flight-recorder JSONL file.

    Parameters
    ----------
    path:
        Path to the JSONL flight-recorder file.
    refresh_interval:
        Seconds between display refreshes.
    max_iterations:
        Stop after this many refreshes (``None`` = run forever).
    tail:
        If given, seed the initial state by reading only the last *tail*
        lines of the file; subsequent incremental reads are still efficient.
    filter_stream:
        If given, only display events whose ``stream`` field matches.
    """
    file_path = Path(path)
    key_ratios: dict[str, list[float]] = {}
    action_counts: dict[str, int] = {}
    timeline: list[dict] = []
    cursor: int = 0

    # Optional tail: seed from last N lines, then set cursor to end
    if tail is not None and file_path.exists():
        text = file_path.read_text(encoding="utf-8")
        lines = [ln for ln in text.splitlines() if ln.strip()]
        for raw in lines[-tail:]:
            try:
                ev = json.loads(raw)
            except json.JSONDecodeError:
                continue
            if filter_stream and ev.get("stream") != filter_stream:
                continue
            _accumulate(ev, key_ratios, action_counts, timeline)
        cursor = file_path.stat().st_size

    iterations = 0
    try:
        with Live(console=console, refresh_per_second=4, screen=True) as live:
            while max_iterations is None or iterations < max_iterations:
                new_events, cursor = _read_file_incremental(file_path, cursor, filter_stream)
                for ev in new_events:
                    _accumulate(ev, key_ratios, action_counts, timeline)

                live.update(
                    _build_layout(key_ratios, action_counts, timeline, path, filter_stream)
                )
                time.sleep(refresh_interval)
                iterations += 1
    except KeyboardInterrupt:
        pass
