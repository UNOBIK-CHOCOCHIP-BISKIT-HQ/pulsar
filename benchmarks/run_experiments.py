from __future__ import annotations

import argparse
import json
import random
import sys
from pathlib import Path

# Allow running from the benchmarks/ directory without install
sys.path.insert(0, str(Path(__file__).parent))

from reporters import write_csv, write_summary_markdown, write_svg_bar_chart
from simulator import simulate_method, summarize


def _render_rich_table(summaries: list[dict]) -> None:
    """Print a rich summary table to the terminal."""
    try:
        from rich.console import Console
        from rich.table import Table

        console = Console()
        table = Table(
            title="[bold cyan]Benchmark Summary[/]",
            show_lines=False,
            header_style="bold cyan",
        )
        table.add_column("Method", style="bold")
        table.add_column("p50 (ms)", justify="right")
        table.add_column("p95 (ms)", justify="right")
        table.add_column("p99 (ms)", justify="right")
        table.add_column("Throughput (msg/s)", justify="right")
        table.add_column("Backlog", justify="right")
        table.add_column("Error Rate", justify="right")

        def _colour(val: float, warn: float, crit: float) -> str:
            if val >= crit:
                return "bold red"
            if val >= warn:
                return "bold yellow"
            return "green"

        for row in summaries:
            p99 = float(row["p99_latency_ms"])
            tput = float(row["mean_throughput_msgs_sec"])
            err = float(row["mean_error_rate"])
            table.add_row(
                str(row["method"]),
                str(row["p50_latency_ms"]),
                str(row["p95_latency_ms"]),
                f"[{_colour(p99, 150, 250)}]{p99}[/]",
                f"[{_colour(5000 - tput, 1000, 2000)}]{tput}[/]",
                str(row["mean_backlog"]),
                f"[{_colour(err, 0.03, 0.08)}]{err}[/]",
            )

        console.print(table)
    except ImportError:
        # Fallback to plain print if rich is not available
        for row in summaries:
            print(json.dumps(row))


def run(profiles_path: Path, output_dir: Path) -> dict[str, str]:
    payload = json.loads(profiles_path.read_text(encoding="utf-8"))
    methods = payload["methods"]
    sample_count = int(payload.get("samples_per_method", 200))
    seed = int(payload.get("seed", 42))

    rng = random.Random(seed)
    output_dir.mkdir(parents=True, exist_ok=True)

    all_rows: list[dict] = []
    summaries: list[dict] = []

    use_rich = sys.stdout.isatty()
    try:
        if use_rich:
            from rich.console import Console
            from rich.progress import BarColumn, MofNCompleteColumn, Progress, TextColumn, TimeElapsedColumn

            progress = Progress(
                TextColumn("[bold cyan]{task.description}"),
                BarColumn(),
                MofNCompleteColumn(),
                TimeElapsedColumn(),
                console=Console(),
            )
        else:
            progress = None
    except ImportError:
        progress = None

    ctx = progress.__enter__() if progress else None

    try:
        task = None
        if ctx is not None:
            task = ctx.add_task("Simulating methods", total=len(methods))

        for method in methods:
            if ctx and task is not None:
                ctx.update(task, description=f"Simulating [cyan]{method['name']}[/]")

            rows = simulate_method(profile=method, sample_count=sample_count, rng=rng)
            all_rows.extend(rows)
            summaries.append(summarize(rows))

            if ctx and task is not None:
                ctx.advance(task)
    finally:
        if progress:
            progress.__exit__(None, None, None)

    samples_csv = output_dir / "benchmark_samples.csv"
    summary_csv = output_dir / "benchmark_summary.csv"
    summary_md = output_dir / "benchmark_summary.md"
    p99_svg = output_dir / "benchmark_p99_latency.svg"
    thr_svg = output_dir / "benchmark_mean_throughput.svg"

    write_csv(samples_csv, all_rows)
    write_csv(summary_csv, summaries)
    write_summary_markdown(summary_md, summaries)
    write_svg_bar_chart(p99_svg, title="p99 Latency by Method",
        x_labels=[str(r["method"]) for r in summaries],
        y_values=[float(r["p99_latency_ms"]) for r in summaries], y_label="Milliseconds")
    write_svg_bar_chart(thr_svg, title="Mean Throughput by Method",
        x_labels=[str(r["method"]) for r in summaries],
        y_values=[float(r["mean_throughput_msgs_sec"]) for r in summaries], y_label="Messages / sec")

    if use_rich:
        _render_rich_table(summaries)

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
