from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

_CLEAR_SCREEN = "\033[2J\033[H"


def watch_flight_file(
    path: str,
    refresh_interval: float = 1.0,
    max_iterations: int | None = None,
) -> None:
    iterations = 0
    try:
        while max_iterations is None or iterations < max_iterations:
            file_path = Path(path)
            key_ratios: dict[str, list[float]] = {}
            action_counts: dict[str, int] = {}

            if file_path.exists():
                for line in file_path.read_text(encoding="utf-8").splitlines():
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        event = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    if event.get("event_type") == "key.decision":
                        meta = event.get("metadata", {})
                        payload = event.get("payload", {})
                        key = payload.get("base_key", "unknown")
                        hot_ratio = float(meta.get("hot_ratio", 0.0))
                        key_ratios.setdefault(key, []).append(hot_ratio)
                    elif event.get("event_type") == "guardrail.decision":
                        action = event.get("payload", {}).get("action", "unknown")
                        action_counts[action] = action_counts.get(action, 0) + 1

            print(_CLEAR_SCREEN, end="", flush=True)
            print(f"=== Hot Key Dashboard — {path} ===\n")

            if key_ratios:
                avg_ratios = {k: sum(v) / len(v) for k, v in key_ratios.items()}
                top_keys = sorted(avg_ratios.items(), key=lambda x: x[1], reverse=True)[:10]
                print(f"{'Key':<30} {'Avg Hot Ratio':>14}")
                print("-" * 46)
                for key, ratio in top_keys:
                    bar = "█" * int(ratio * 30)
                    print(f"{key:<30} {ratio:>13.4f}  {bar}")
            else:
                print("No key.decision events yet.")

            print()
            print("SLO Guardrail Decisions:")
            for action, count in sorted(action_counts.items()):
                print(f"  {action}: {count}")

            time.sleep(refresh_interval)
            iterations += 1
    except KeyboardInterrupt:
        pass
