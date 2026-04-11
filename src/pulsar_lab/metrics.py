from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from typing import Any


def _percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = max(0, min(len(ordered) - 1, int(round((p / 100.0) * (len(ordered) - 1)))))
    return ordered[idx]


@dataclass
class SessionMetrics:
    start_time: float = field(default_factory=time.monotonic)
    messages_sent: int = 0
    messages_rejected: int = 0
    messages_throttled: int = 0
    bytes_sent: int = 0
    latencies_ms: list[float] = field(default_factory=list)

    def record_sent(self, payload_bytes: bytes, latency_ms: float) -> None:
        self.messages_sent += 1
        self.bytes_sent += len(payload_bytes)
        self.latencies_ms.append(latency_ms)

    def record_rejected(self) -> None:
        self.messages_rejected += 1

    def record_throttled(self) -> None:
        self.messages_throttled += 1

    def to_dict(self) -> dict[str, Any]:
        elapsed = time.monotonic() - self.start_time
        p99 = _percentile(self.latencies_ms, 99) if self.latencies_ms else 0.0
        return {
            "elapsed_s": round(elapsed, 3),
            "messages_sent": self.messages_sent,
            "messages_rejected": self.messages_rejected,
            "messages_throttled": self.messages_throttled,
            "bytes_sent": self.bytes_sent,
            "throughput_msgs_s": round(self.messages_sent / max(elapsed, 0.001), 2),
            "throughput_bytes_s": round(self.bytes_sent / max(elapsed, 0.001), 2),
            "p50_latency_ms": round(_percentile(self.latencies_ms, 50), 3) if self.latencies_ms else 0.0,
            "p99_latency_ms": round(p99, 3),
        }

    def write_jsonl(self, path: str) -> None:
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(self.to_dict()) + "\n")
