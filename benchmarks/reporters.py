from __future__ import annotations

import csv
from pathlib import Path


def write_csv(path: Path, rows: list[dict]) -> None:
    if not rows:
        return
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def write_summary_markdown(path: Path, rows: list[dict]) -> None:
    lines = [
        "# Benchmark Summary",
        "",
        "| Method | p50 Lat (ms) | p95 Lat (ms) | p99 Lat (ms) | Mean Throughput | Mean Backlog | Mean Error | Mean Cost |",
        "|---|---:|---:|---:|---:|---:|---:|---:|",
    ]

    for row in rows:
        lines.append(
            "| {method} | {p50_latency_ms} | {p95_latency_ms} | {p99_latency_ms} | "
            "{mean_throughput_msgs_sec} | {mean_backlog} | {mean_error_rate} | {mean_cost_index} |".format(**row)
        )

    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def write_svg_bar_chart(
    path: Path,
    *,
    title: str,
    x_labels: list[str],
    y_values: list[float],
    y_label: str,
) -> None:
    width = 920
    height = 420
    margin = 60
    plot_width = width - (2 * margin)
    plot_height = height - (2 * margin)

    max_val = max(y_values) if y_values else 1
    if max_val <= 0:
        max_val = 1

    bar_width = plot_width / max(1, len(y_values))

    bars = []
    labels = []
    for idx, value in enumerate(y_values):
        x = margin + idx * bar_width + (bar_width * 0.15)
        usable = bar_width * 0.7
        bar_h = (value / max_val) * (plot_height * 0.9)
        y = margin + plot_height - bar_h
        bars.append(f'<rect x="{x:.1f}" y="{y:.1f}" width="{usable:.1f}" height="{bar_h:.1f}" fill="#2266cc" />')

        labels.append(
            f'<text x="{x + usable / 2:.1f}" y="{margin + plot_height + 18:.1f}" '
            f'font-size="12" text-anchor="middle">{x_labels[idx]}</text>'
        )
        labels.append(
            f'<text x="{x + usable / 2:.1f}" y="{y - 8:.1f}" '
            f'font-size="12" text-anchor="middle">{value:.2f}</text>'
        )

    svg = f'''<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}">
  <rect width="100%" height="100%" fill="#ffffff" />
  <text x="{width / 2}" y="28" text-anchor="middle" font-size="20" font-family="Arial">{title}</text>
  <line x1="{margin}" y1="{margin + plot_height}" x2="{margin + plot_width}" y2="{margin + plot_height}" stroke="#222" />
  <line x1="{margin}" y1="{margin}" x2="{margin}" y2="{margin + plot_height}" stroke="#222" />
  <text x="20" y="{margin + plot_height / 2}" transform="rotate(-90 20,{margin + plot_height / 2})" font-size="13" font-family="Arial">{y_label}</text>
  {''.join(bars)}
  {''.join(labels)}
</svg>
'''
    path.write_text(svg, encoding="utf-8")
