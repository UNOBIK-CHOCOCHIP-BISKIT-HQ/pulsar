"""Entry point wrapper for benchmark simulation."""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path


def main() -> int:
    # Add benchmarks dir to path so we can import simulator/reporters
    benchmarks_dir = Path(__file__).parent.parent.parent / "benchmarks"
    if str(benchmarks_dir) not in sys.path:
        sys.path.insert(0, str(benchmarks_dir))

    try:
        from reporters import write_csv, write_summary_markdown, write_svg_bar_chart
        from simulator import simulate_method, summarize
    except ImportError as exc:
        print(f"Could not import benchmark modules: {exc}", file=sys.stderr)
        return 1

    import random

    parser = argparse.ArgumentParser(description="Run reproducible capstone benchmark simulation")
    parser.add_argument("--profiles", default="benchmarks/profiles.json")
    parser.add_argument("--output-dir", default="artifacts/results")
    args = parser.parse_args()

    profiles_path = Path(args.profiles)
    output_dir = Path(args.output_dir)

    payload = json.loads(profiles_path.read_text(encoding="utf-8"))
    methods = payload["methods"]
    sample_count = int(payload.get("samples_per_method", 200))
    seed = int(payload.get("seed", 42))
    rng = random.Random(seed)
    output_dir.mkdir(parents=True, exist_ok=True)

    all_rows: list[dict] = []
    summaries: list[dict] = []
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
    write_svg_bar_chart(p99_svg, title="p99 Latency by Method",
        x_labels=[str(r["method"]) for r in summaries],
        y_values=[float(r["p99_latency_ms"]) for r in summaries], y_label="Milliseconds")
    write_svg_bar_chart(thr_svg, title="Mean Throughput by Method",
        x_labels=[str(r["method"]) for r in summaries],
        y_values=[float(r["mean_throughput_msgs_sec"]) for r in summaries], y_label="Messages / sec")

    outputs = {
        "samples_csv": str(samples_csv),
        "summary_csv": str(summary_csv),
        "summary_md": str(summary_md),
        "p99_svg": str(p99_svg),
        "throughput_svg": str(thr_svg),
    }
    print(json.dumps(outputs, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
