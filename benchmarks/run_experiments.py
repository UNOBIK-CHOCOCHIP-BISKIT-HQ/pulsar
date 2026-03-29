from __future__ import annotations

import argparse
import csv
import json
import math
import random
from pathlib import Path


def percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = max(0, min(len(ordered) - 1, int(round((p / 100.0) * (len(ordered) - 1)))))
    return ordered[idx]


def write_svg_bar_chart(path: Path, *, title: str, x_labels: list[str], y_values: list[float], y_label: str) -> None:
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


def simulate_method(profile: dict[str, float | str], sample_count: int, rng: random.Random) -> list[dict[str, float | str]]:
    rows: list[dict[str, float | str]] = []

    base_latency = 80.0
    base_backlog = 450.0
    base_throughput = 2400.0
    base_cost = 1.0

    for _ in range(sample_count):
        burst = rng.random()
        burst_multiplier = 1.0 + (0.9 if burst > 0.85 else 0.0)

        noise = rng.uniform(0.9, 1.1)
        latency_ms = base_latency * burst_multiplier * float(profile["latency_multiplier"]) * noise
        backlog = base_backlog * burst_multiplier * float(profile["backlog_multiplier"]) * rng.uniform(0.8, 1.2)
        throughput = base_throughput * float(profile["throughput_multiplier"]) * rng.uniform(0.9, 1.1)
        cost = base_cost * float(profile["cost_multiplier"]) * (1 + abs(math.sin(rng.random() * 2.4)) * 0.15)

        error_rate = min(0.2, max(0.0001, (latency_ms / 1000.0) * 0.04 + rng.uniform(0.0, 0.01)))

        rows.append(
            {
                "method": str(profile["name"]),
                "latency_ms": round(latency_ms, 4),
                "backlog": round(backlog, 4),
                "throughput_msgs_sec": round(throughput, 4),
                "cost_index": round(cost, 4),
                "error_rate": round(error_rate, 6),
            }
        )

    return rows


def summarize(rows: list[dict[str, float | str]]) -> dict[str, float | str]:
    latencies = [float(item["latency_ms"]) for item in rows]
    throughputs = [float(item["throughput_msgs_sec"]) for item in rows]
    backlogs = [float(item["backlog"]) for item in rows]
    costs = [float(item["cost_index"]) for item in rows]
    errors = [float(item["error_rate"]) for item in rows]

    return {
        "method": str(rows[0]["method"]) if rows else "unknown",
        "p50_latency_ms": round(percentile(latencies, 50), 4),
        "p95_latency_ms": round(percentile(latencies, 95), 4),
        "p99_latency_ms": round(percentile(latencies, 99), 4),
        "mean_throughput_msgs_sec": round(sum(throughputs) / max(1, len(throughputs)), 4),
        "mean_backlog": round(sum(backlogs) / max(1, len(backlogs)), 4),
        "mean_error_rate": round(sum(errors) / max(1, len(errors)), 6),
        "mean_cost_index": round(sum(costs) / max(1, len(costs)), 4),
    }


def write_csv(path: Path, rows: list[dict[str, float | str]]) -> None:
    if not rows:
        return
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def write_summary_markdown(path: Path, rows: list[dict[str, float | str]]) -> None:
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


def run(profiles_path: Path, output_dir: Path) -> dict[str, str]:
    payload = json.loads(profiles_path.read_text(encoding="utf-8"))
    methods = payload["methods"]
    sample_count = int(payload.get("samples_per_method", 200))
    seed = int(payload.get("seed", 42))

    rng = random.Random(seed)

    output_dir.mkdir(parents=True, exist_ok=True)

    all_rows: list[dict[str, float | str]] = []
    summaries: list[dict[str, float | str]] = []

    for method in methods:
        rows = simulate_method(profile=method, sample_count=sample_count, rng=rng)
        all_rows.extend(rows)
        summaries.append(summarize(rows))

    samples_csv = output_dir / "benchmark_samples.csv"
    summary_csv = output_dir / "benchmark_summary.csv"
    summary_md = output_dir / "benchmark_summary.md"
    p99_svg = output_dir / "benchmark_p99_latency.svg"
    thr_svg = output_dir / "benchmark_mean_throughput.svg"

    write_csv(samples_csv, all_rows)
    write_csv(summary_csv, summaries)
    write_summary_markdown(summary_md, summaries)

    write_svg_bar_chart(
        p99_svg,
        title="p99 Latency by Method",
        x_labels=[str(row["method"]) for row in summaries],
        y_values=[float(row["p99_latency_ms"]) for row in summaries],
        y_label="Milliseconds",
    )

    write_svg_bar_chart(
        thr_svg,
        title="Mean Throughput by Method",
        x_labels=[str(row["method"]) for row in summaries],
        y_values=[float(row["mean_throughput_msgs_sec"]) for row in summaries],
        y_label="Messages / sec",
    )

    return {
        "samples_csv": str(samples_csv),
        "summary_csv": str(summary_csv),
        "summary_md": str(summary_md),
        "p99_svg": str(p99_svg),
        "throughput_svg": str(thr_svg),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Run reproducible capstone benchmark simulation")
    parser.add_argument("--profiles", default="benchmarks/profiles.json")
    parser.add_argument("--output-dir", default="artifacts/results")
    args = parser.parse_args()

    outputs = run(profiles_path=Path(args.profiles), output_dir=Path(args.output_dir))
    print(json.dumps(outputs, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
