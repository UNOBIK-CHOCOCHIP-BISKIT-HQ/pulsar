from __future__ import annotations

import json
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class ReplayOptions:
    speed: float = 1.0
    max_events: int | None = None


class FlightRecorder:
    """Append-only timeline recorder for producer/consumer/control events."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def record(
        self,
        *,
        event_type: str,
        stream: str,
        payload: dict[str, Any] | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        event = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "event_type": event_type,
            "stream": stream,
            "payload": payload or {},
            "metadata": metadata or {},
        }
        with self.path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(event, sort_keys=True) + "\n")


def load_recording(path: str | Path) -> list[dict[str, Any]]:
    file_path = Path(path)
    if not file_path.exists():
        raise FileNotFoundError(f"recording not found: {file_path}")

    events: list[dict[str, Any]] = []
    with file_path.open("r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            events.append(json.loads(line))
    return events


def replay_recording(path: str | Path, options: ReplayOptions | None = None) -> list[dict[str, Any]]:
    opts = options or ReplayOptions()
    if opts.speed <= 0:
        raise ValueError("replay speed must be > 0")

    events = load_recording(path)
    replayed: list[dict[str, Any]] = []

    last_ts: datetime | None = None
    for idx, event in enumerate(events):
        if opts.max_events is not None and idx >= opts.max_events:
            break

        current_ts = datetime.fromisoformat(event["timestamp"])
        if last_ts is not None:
            delay = (current_ts - last_ts).total_seconds() / opts.speed
            if delay > 0:
                time.sleep(min(delay, 2.0))

        replayed.append(event)
        last_ts = current_ts

    return replayed
