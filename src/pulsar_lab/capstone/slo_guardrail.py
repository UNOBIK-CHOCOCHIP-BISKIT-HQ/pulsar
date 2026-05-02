from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol, runtime_checkable

logger = logging.getLogger("pulsar_lab.slo_guardrail")


@dataclass(frozen=True)
class SLOTargets:
    max_p99_latency_ms: float
    max_backlog: int
    max_error_rate: float

    def __post_init__(self) -> None:
        if self.max_p99_latency_ms <= 0:
            raise ValueError("max_p99_latency_ms must be > 0")
        if self.max_backlog <= 0:
            raise ValueError("max_backlog must be > 0")
        if self.max_error_rate <= 0:
            raise ValueError("max_error_rate must be > 0")


@dataclass(frozen=True)
class SystemSnapshot:
    p99_latency_ms: float
    backlog: int
    error_rate: float

    @staticmethod
    def from_dict(data: dict[str, Any]) -> SystemSnapshot:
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


class SnapshotStore:
    """Wrapper around a sequence of SystemSnapshot objects loaded from disk."""

    def __init__(self, snapshots: list[SystemSnapshot]) -> None:
        self._snapshots = snapshots

    @classmethod
    def from_path(cls, path: str | Path) -> SnapshotStore:
        return cls(load_snapshot_sequence(path))

    @property
    def snapshots(self) -> list[SystemSnapshot]:
        return list(self._snapshots)

    def __iter__(self):
        return iter(self._snapshots)

    def __len__(self) -> int:
        return len(self._snapshots)


@runtime_checkable
class GuardrailControllerProtocol(Protocol):
    def decide(self, snapshot: SystemSnapshot) -> GuardrailDecision: ...


class PIDGuardrailController:
    """PID-based guardrail controller for smooth throttle control."""

    def __init__(
        self,
        targets: SLOTargets,
        kp: float = 1.0,
        ki: float = 0.1,
        kd: float = 0.5,
        soft_limit_ratio: float = 0.8,
    ) -> None:
        self.targets = targets
        self.kp = kp
        self.ki = ki
        self.kd = kd
        self.soft_limit_ratio = soft_limit_ratio
        self._integral: float = 0.0
        self._last_worst: float | None = None

    def _ratios(self, snapshot: SystemSnapshot) -> dict[str, float]:
        return {
            "latency": snapshot.p99_latency_ms / self.targets.max_p99_latency_ms,
            "backlog": snapshot.backlog / self.targets.max_backlog,
            "errors": snapshot.error_rate / self.targets.max_error_rate,
        }

    def decide(self, snapshot: SystemSnapshot) -> GuardrailDecision:
        ratios = self._ratios(snapshot)
        worst = max(ratios.values())
        
        # Detect cyclical mock jump (massive sudden drop) and reset PID state
        if self._last_worst is not None and (self._last_worst - worst) > 0.5:
            logger.debug("Cyclical jump detected, resetting PID state")
            self._integral = 0.0
            self._last_worst = None

        error = worst - self.soft_limit_ratio
        proportional = self.kp * error
        self._integral = max(0.0, min(4.0, self._integral + self.ki * error))
        derivative = self.kd * (worst - self._last_worst) if self._last_worst is not None else 0.0
        pid_output = proportional + self._integral + derivative
        self._last_worst = worst
        logger.debug("PID: worst=%.3f error=%.3f pid=%.3f", worst, error, pid_output)

        if worst >= 1.0:
            return GuardrailDecision(
                action="reject",
                reason=f"PID output={pid_output:.3f} hard SLO breach",
                throttle_multiplier=1.0,
                risk_index=worst,
            )
        if pid_output > 0:
            throttle = min(4.0, 1.0 + pid_output)
            return GuardrailDecision(
                action="throttle",
                reason=f"PID output={pid_output:.3f}",
                throttle_multiplier=throttle,
                risk_index=worst,
            )
        return GuardrailDecision(
            action="allow",
            reason=f"PID output={pid_output:.3f}",
            throttle_multiplier=1.0,
            risk_index=worst,
        )
