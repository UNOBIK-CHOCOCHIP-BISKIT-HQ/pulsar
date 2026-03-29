from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class SLOTargets:
    max_p99_latency_ms: float
    max_backlog: int
    max_error_rate: float


@dataclass(frozen=True)
class SystemSnapshot:
    p99_latency_ms: float
    backlog: int
    error_rate: float

    @staticmethod
    def from_dict(data: dict[str, Any]) -> "SystemSnapshot":
        return SystemSnapshot(
            p99_latency_ms=float(data.get("p99_latency_ms", 0)),
            backlog=int(data.get("backlog", 0)),
            error_rate=float(data.get("error_rate", 0)),
        )


@dataclass(frozen=True)
class GuardrailDecision:
    action: str
    reason: str
    throttle_multiplier: float
    risk_index: float


class SLOGuardrailController:
    """Simple policy controller that protects producer traffic under SLO pressure."""

    def __init__(self, targets: SLOTargets, soft_limit_ratio: float = 0.8) -> None:
        if soft_limit_ratio <= 0 or soft_limit_ratio >= 1:
            raise ValueError("soft_limit_ratio must be between 0 and 1")
        self.targets = targets
        self.soft_limit_ratio = soft_limit_ratio

    def _ratios(self, snapshot: SystemSnapshot) -> dict[str, float]:
        return {
            "latency": snapshot.p99_latency_ms / self.targets.max_p99_latency_ms,
            "backlog": snapshot.backlog / self.targets.max_backlog,
            "errors": snapshot.error_rate / self.targets.max_error_rate,
        }

    def decide(self, snapshot: SystemSnapshot) -> GuardrailDecision:
        ratios = self._ratios(snapshot)
        worst = max(ratios.values())

        if worst >= 1.0:
            return GuardrailDecision(
                action="reject",
                reason=f"hard SLO breach detected ({ratios})",
                throttle_multiplier=1.0,
                risk_index=worst,
            )

        if worst >= self.soft_limit_ratio:
            throttle = min(4.0, 1.0 + (worst - self.soft_limit_ratio) * 6.0)
            return GuardrailDecision(
                action="throttle",
                reason=f"approaching SLO budget ({ratios})",
                throttle_multiplier=throttle,
                risk_index=worst,
            )

        return GuardrailDecision(
            action="allow",
            reason="healthy headroom",
            throttle_multiplier=1.0,
            risk_index=worst,
        )


def load_snapshot_sequence(path: str | Path) -> list[SystemSnapshot]:
    payload = json.loads(Path(path).read_text(encoding="utf-8"))
    if isinstance(payload, list):
        return [SystemSnapshot.from_dict(item) for item in payload]
    if isinstance(payload, dict):
        return [SystemSnapshot.from_dict(payload)]
    raise ValueError("snapshot file must be a JSON object or array of objects")
