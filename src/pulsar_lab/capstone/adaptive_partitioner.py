from __future__ import annotations

import hashlib
import logging
from collections import Counter, deque
from dataclasses import dataclass

logger = logging.getLogger("pulsar_lab.adaptive_partitioner")


@dataclass(frozen=True)
class AdaptiveDecision:
    base_key: str
    chosen_key: str
    is_hot: bool
    hot_ratio: float
    shard_count: int


class AdaptiveKeyPartitioner:
    """Detect hot keys online and shard only those keys.

    Goal: reduce partition hotspots while preserving key-level ordering for non-hot keys.
    """

    def __init__(
        self,
        *,
        window_size: int = 500,
        min_messages_for_adaptation: int = 10,
        hot_key_threshold: float = 0.20,
        max_shards: int = 8,
    ) -> None:
        if window_size <= 0:
            raise ValueError("window_size must be > 0")
        if max_shards <= 1:
            raise ValueError("max_shards must be > 1")
        self.window_size = window_size
        self.min_messages_for_adaptation = min_messages_for_adaptation
        self.hot_key_threshold = hot_key_threshold
        self.max_shards = max_shards
        self._window: deque[str] = deque(maxlen=window_size)

    def _hot_ratio(self, base_key: str) -> float:
        if not self._window:
            return 0.0
        counts = Counter(self._window)
        return counts[base_key] / len(self._window)

    def _shard_count(self, ratio: float) -> int:
        if ratio < self.hot_key_threshold:
            return 1
        normalized = min(1.0, ratio / 0.95)
        # Scale shard count smoothly with hotness.
        return max(2, min(self.max_shards, int(round(1 + normalized * (self.max_shards - 1)))))

    @staticmethod
    def _stable_shard(base_key: str, event_id: str, shard_count: int) -> int:
        digest = hashlib.sha256(f"{base_key}:{event_id}".encode()).hexdigest()
        return int(digest[:12], 16) % shard_count

    def choose_key(self, *, base_key: str, event_id: str) -> AdaptiveDecision:
        self._window.append(base_key)
        ratio = self._hot_ratio(base_key)

        if len(self._window) < self.min_messages_for_adaptation:
            return AdaptiveDecision(
                base_key=base_key,
                chosen_key=base_key,
                is_hot=False,
                hot_ratio=ratio,
                shard_count=1,
            )

        shard_count = self._shard_count(ratio)
        if shard_count == 1:
            return AdaptiveDecision(
                base_key=base_key,
                chosen_key=base_key,
                is_hot=False,
                hot_ratio=ratio,
                shard_count=1,
            )

        shard = self._stable_shard(base_key=base_key, event_id=event_id, shard_count=shard_count)
        return AdaptiveDecision(
            base_key=base_key,
            chosen_key=f"{base_key}#hot-{shard}",
            is_hot=True,
            hot_ratio=ratio,
            shard_count=shard_count,
        )

    def hot_key_snapshot(self) -> list[dict[str, float | str]]:
        if not self._window:
            return []
        counts = Counter(self._window)
        total = len(self._window)
        hot: list[dict[str, float | str]] = []
        for key, count in counts.items():
            ratio = count / total
            if ratio >= self.hot_key_threshold:
                hot.append({"key": key, "ratio": round(ratio, 4)})
        hot.sort(key=lambda item: float(item["ratio"]), reverse=True)
        return hot
