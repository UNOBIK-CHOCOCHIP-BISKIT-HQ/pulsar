from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .events import LabEvent

logger = logging.getLogger("pulsar_lab.flight_recorder")


@dataclass(frozen=True)
class ReplayOptions:
    speed: float = 1.0
    max_events: int | None = None


class FlightRecorder:
    """Append-only timeline recorder for producer/consumer/control events.

    Opens the output file immediately on construction and keeps it open for the
    lifetime of the recorder.  Callers **must** ensure the file is closed, either
    by using the recorder as a context manager (``with FlightRecorder(path) as r:``)
    or by calling ``recorder.close()`` explicitly when done.
    """

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._fh = self.path.open("a", encoding="utf-8")

    def record(
        self,
        event: LabEvent | None = None,
        *,
        event_type: str = "",
        stream: str = "",
        payload: dict[str, Any] | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        if event is not None:
            row = event.to_record_dict()
            row["timestamp"] = event.timestamp
        else:
            row = {
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "event_type": event_type,
                "stream": stream,
                "payload": payload or {},
                "metadata": metadata or {},
            }
        logger.debug("Recording event type=%s stream=%s", row.get("event_type"), row.get("stream"))
        self._fh.write(json.dumps(row, sort_keys=True) + "\n")
        self._fh.flush()

    def close(self) -> None:
        self._fh.close()

    def __enter__(self) -> FlightRecorder:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()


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
