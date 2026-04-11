"""Live benchmark runner: streams results from the Pulsar simulation in real time."""
from __future__ import annotations

import argparse
import json
import random
import sys
import time
from pathlib import Path

# Allow running from benchmarks/ directory
_HERE = Path(__file__).parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

from simulator import simulate_method, summarize  # noqa: E402


def live_run(profiles_path: Path, tick_interval: float = 0.5) -> None:
    payload = json.loads(profiles_path.read_text(encoding="utf-8"))
    methods = payload["methods"]
    sample_count = int(payload.get("samples_per_method", 200))
    seed = int(payload.get("seed", 42))
    rng = random.Random(seed)

    print(f"{'Method':<30} {'p99 Lat (ms)':>14} {'Throughput msg/s':>18} {'Error Rate':>12}")
    print("-" * 78)

    for method in methods:
        rows = simulate_method(profile=method, sample_count=sample_count, rng=rng)
        summary = summarize(rows)
        print(
            f"{summary['method']:<30} {summary['p99_latency_ms']:>14.2f} "
            f"{summary['mean_throughput_msgs_sec']:>18.2f} {summary['mean_error_rate']:>12.6f}"
        )
        time.sleep(tick_interval)

    print("\nDone.")


def main() -> int:
    parser = argparse.ArgumentParser(description="Live benchmark simulation")
    parser.add_argument("--profiles", default="benchmarks/profiles.json")
    parser.add_argument("--tick-interval", type=float, default=0.5)
    args = parser.parse_args()
    live_run(profiles_path=Path(args.profiles), tick_interval=args.tick_interval)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
