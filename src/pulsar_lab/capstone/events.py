from __future__ import annotations

from dataclasses import dataclass, field, asdict
from typing import Any


@dataclass(frozen=True)
class LabEvent:
    timestamp: str
    event_type: str
    stream: str

    def to_record_dict(self) -> dict[str, Any]:
        d = asdict(self)
        return {
            "event_type": d.pop("event_type"),
            "stream": d.pop("stream"),
            "payload": {k: v for k, v in d.items() if k != "timestamp"},
            "metadata": {"timestamp": self.timestamp},
        }


@dataclass(frozen=True)
class KeyDecisionEvent(LabEvent):
    base_key: str = ""
    chosen_key: str = ""
    is_hot: bool = False
    hot_ratio: float = 0.0

    def to_record_dict(self) -> dict[str, Any]:
        return {
            "event_type": self.event_type,
            "stream": self.stream,
            "payload": {
                "base_key": self.base_key,
                "chosen_key": self.chosen_key,
            },
            "metadata": {
                "timestamp": self.timestamp,
                "is_hot": self.is_hot,
                "hot_ratio": self.hot_ratio,
            },
        }


@dataclass(frozen=True)
class GuardrailDecisionEvent(LabEvent):
    event_id: str = ""
    action: str = ""
    reason: str = ""
    risk_index: float = 0.0
    throttle_multiplier: float = 1.0

    def to_record_dict(self) -> dict[str, Any]:
        return {
            "event_type": self.event_type,
            "stream": self.stream,
            "payload": {
                "event_id": self.event_id,
                "action": self.action,
            },
            "metadata": {
                "timestamp": self.timestamp,
                "reason": self.reason,
                "risk_index": self.risk_index,
                "throttle_multiplier": self.throttle_multiplier,
            },
        }


@dataclass(frozen=True)
class ProducerSentEvent(LabEvent):
    event_id: str = ""
    message_id: str = ""
    partition_key: str = ""

    def to_record_dict(self) -> dict[str, Any]:
        return {
            "event_type": self.event_type,
            "stream": self.stream,
            "payload": {
                "event_id": self.event_id,
                "message_id": self.message_id,
            },
            "metadata": {
                "timestamp": self.timestamp,
                "partition_key": self.partition_key,
            },
        }
