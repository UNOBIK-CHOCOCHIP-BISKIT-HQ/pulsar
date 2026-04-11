from __future__ import annotations

import csv
import math
import random
from pathlib import Path


def percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = max(0, min(len(ordered) - 1, int(round((p / 100.0) * (len(ordered) - 1)))))
    return ordered[idx]


def simulate_method(profile: dict, sample_count: int, rng: random.Random) -> list[dict]:
    rows: list[dict] = []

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


def summarize(rows: list[dict]) -> dict:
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
