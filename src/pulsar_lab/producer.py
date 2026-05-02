from __future__ import annotations

import json
import logging
import random
import threading
import time
from collections.abc import Sequence
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

import pulsar

from .capstone.adaptive_partitioner import AdaptiveKeyPartitioner
from .capstone.flight_recorder import FlightRecorder
from .capstone.slo_guardrail import SLOGuardrailController, SystemSnapshot
from .client import managed_client
from .metrics import SessionMetrics
from .models import OrderEvent

logger = logging.getLogger("pulsar_lab.producer")

_HEALTHY_FALLBACK_SNAPSHOT = SystemSnapshot(p99_latency_ms=20.0, backlog=20, error_rate=0.001)


_COMPRESSION_TYPES: dict[str, pulsar._pulsar.CompressionType] = {
    "none": pulsar.CompressionType.NONE,
    "lz4": pulsar.CompressionType.LZ4,
    "zlib": pulsar.CompressionType.ZLib,
    "zstd": pulsar.CompressionType.ZSTD,
    "snappy": pulsar.CompressionType.SNAPPY,
}


def _pick_partition_key(index: int, key_space: int) -> str:
    return f"customer-{index % key_space}"


def produce_json_messages(
    service_url: str,
    topic: str,
    *,
    count: int,
    interval_ms: int,
    key_space: int,
    compression: str,
    batching_enabled: bool,
) -> list[dict[str, Any]]:
    produced: list[dict[str, Any]] = []
    with managed_client(service_url) as client:
        producer = client.create_producer(
            topic=topic,
            producer_name="pulsar-lab-json-producer",
            compression_type=_COMPRESSION_TYPES[compression],
            batching_enabled=batching_enabled,
            block_if_queue_full=True,
        )

        for index in range(1, count + 1):
            payload = {
                "event_id": str(uuid4()),
                "sequence": index,
                "event_type": "order.created",
                "amount": round(random.uniform(10.0, 400.0), 2),
                "created_at": datetime.now(timezone.utc).isoformat(),
            }
            payload_bytes = json.dumps(payload, separators=(",", ":")).encode("utf-8")
            key = _pick_partition_key(index=index, key_space=key_space)
            msg_id = producer.send(
                payload_bytes,
                partition_key=key,
                properties={"kind": "json-demo", "source": "pulsar-lab"},
            )
            produced.append(
                {
                    "message_id": str(msg_id),
                    "partition_key": key,
                    "payload": payload,
                }
            )
            if interval_ms > 0:
                time.sleep(interval_ms / 1000)

        producer.flush()
    return produced


def produce_order_events(
    service_url: str,
    topic: str,
    *,
    count: int,
    interval_ms: int,
) -> list[dict[str, Any]]:
    produced: list[dict[str, Any]] = []
    with managed_client(service_url) as client:
        producer = client.create_producer(
            topic=topic,
            producer_name="pulsar-lab-order-producer",
            schema=pulsar.schema.JsonSchema(OrderEvent),
            compression_type=pulsar.CompressionType.LZ4,
            batching_enabled=True,
            block_if_queue_full=True,
        )

        for index in range(1, count + 1):
            event = OrderEvent(
                order_id=f"ord-{index:05d}",
                customer_id=f"customer-{(index % 8) + 1:02d}",
                amount=round(25.0 + (index * 2.75), 2),
                currency="USD",
                created_at=datetime.now(timezone.utc).isoformat(),
            )
            msg_id = producer.send(event, partition_key=event.customer_id)
            produced.append(
                {
                    "message_id": str(msg_id),
                    "order_id": event.order_id,
                    "customer_id": event.customer_id,
                    "amount": event.amount,
                }
            )
            if interval_ms > 0:
                time.sleep(interval_ms / 1000)

        producer.flush()
    return produced


def produce_capstone_messages(
    service_url: str,
    topic: str,
    *,
    count: int,
    interval_ms: int,
    key_space: int,
    compression: str,
    batching_enabled: bool,
    partitioner: AdaptiveKeyPartitioner | None = None,
    guardrail: SLOGuardrailController | None = None,
    snapshots: Sequence[SystemSnapshot] | None = None,
    recorder: FlightRecorder | None = None,
) -> dict[str, Any]:
    produced: list[dict[str, Any]] = []
    rejected = 0
    throttled = 0
    metrics = SessionMetrics()

    snapshot_seq = list(snapshots or [])
    if not snapshot_seq:
        logger.warning(
            "No snapshot sequence supplied to capstone producer — using always-healthy fallback "
            "(p99_latency_ms=%.1f, backlog=%d, error_rate=%.4f). "
            "SLO guardrail decisions will not reflect real system state.",
            _HEALTHY_FALLBACK_SNAPSHOT.p99_latency_ms,
            _HEALTHY_FALLBACK_SNAPSHOT.backlog,
            _HEALTHY_FALLBACK_SNAPSHOT.error_rate,
        )
        snapshot_seq = [_HEALTHY_FALLBACK_SNAPSHOT]

    with managed_client(service_url) as client:
        producer = client.create_producer(
            topic=topic,
            producer_name="pulsar-lab-capstone-producer",
            compression_type=_COMPRESSION_TYPES[compression],
            batching_enabled=batching_enabled,
            block_if_queue_full=True,
        )

        for index in range(1, count + 1):
            payload = {
                "event_id": str(uuid4()),
                "sequence": index,
                "event_type": "order.created",
                "amount": round(random.uniform(10.0, 400.0), 2),
                "created_at": datetime.now(timezone.utc).isoformat(),
            }
            payload_bytes = json.dumps(payload, separators=(",", ":")).encode("utf-8")

            base_key = _pick_partition_key(index=index, key_space=key_space)
            adaptive = (
                partitioner.choose_key(base_key=base_key, event_id=str(payload["event_id"]))
                if partitioner is not None
                else None
            )
            partition_key = adaptive.chosen_key if adaptive is not None else base_key

            if recorder is not None:
                recorder.record(
                    event_type="key.decision",
                    stream=topic,
                    payload={
                        "base_key": base_key,
                        "chosen_key": partition_key,
                        "event_id": payload["event_id"],
                    },
                    metadata={
                        "is_hot": adaptive.is_hot if adaptive else False,
                        "hot_ratio": adaptive.hot_ratio if adaptive else 0.0,
                    },
                )

            if guardrail is not None:
                snapshot = snapshot_seq[(index - 1) % len(snapshot_seq)]
                decision = guardrail.decide(snapshot=snapshot)
                if recorder is not None:
                    recorder.record(
                        event_type="guardrail.decision",
                        stream=topic,
                        payload={"event_id": payload["event_id"], "action": decision.action},
                        metadata={
                            "reason": decision.reason,
                            "risk_index": decision.risk_index,
                            "throttle_multiplier": decision.throttle_multiplier,
                        },
                    )
                if decision.action == "reject":
                    rejected += 1
                    metrics.record_rejected()
                    continue
                if decision.action == "throttle":
                    throttled += 1
                    metrics.record_throttled()
                    time.sleep((interval_ms / 1000 or 0.01) * decision.throttle_multiplier)

            t0 = time.monotonic()
            msg_id = producer.send(
                payload_bytes,
                partition_key=partition_key,
                properties={"kind": "capstone-json", "source": "pulsar-lab"},
            )
            latency_ms = (time.monotonic() - t0) * 1000
            metrics.record_sent(payload_bytes, latency_ms)
            produced.append(
                {
                    "message_id": str(msg_id),
                    "partition_key": partition_key,
                    "payload": payload,
                }
            )
            if recorder is not None:
                recorder.record(
                    event_type="producer.sent",
                    stream=topic,
                    payload={"event_id": payload["event_id"], "message_id": str(msg_id)},
                    metadata={"partition_key": partition_key, "latency_ms": latency_ms},
                )
            if interval_ms > 0:
                time.sleep(interval_ms / 1000)

        producer.flush()
    return {
        "produced": produced,
        "produced_count": len(produced),
        "rejected_count": rejected,
        "throttled_count": throttled,
        "hot_keys": partitioner.hot_key_snapshot() if partitioner is not None else [],
        "metrics": metrics.to_dict(),
    }


def produce_json_messages_async(
    service_url: str,
    topic: str,
    *,
    count: int,
    interval_ms: int,
    key_space: int,
    compression: str,
    batching_enabled: bool,
) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []
    lock = threading.Lock()
    completed = threading.Event()
    pending = [count]

    def make_callback(entry: dict[str, Any]):
        def callback(res, msg_id):
            with lock:
                try:
                    if res == pulsar.Result.Ok:
                        entry["message_id"] = str(msg_id)
                        results.append(entry)
                    else:
                        logger.warning("Async send failed with result: %s", res)
                finally:
                    pending[0] -= 1
                    if pending[0] <= 0:
                        completed.set()
        return callback

    with managed_client(service_url) as client:
        producer = client.create_producer(
            topic=topic,
            producer_name="pulsar-lab-json-producer-async",
            compression_type=_COMPRESSION_TYPES[compression],
            batching_enabled=batching_enabled,
            block_if_queue_full=True,
        )
        for index in range(1, count + 1):
            payload = {
                "event_id": str(uuid4()),
                "sequence": index,
                "event_type": "order.created",
                "amount": round(random.uniform(10.0, 400.0), 2),
                "created_at": datetime.now(timezone.utc).isoformat(),
            }
            payload_bytes = json.dumps(payload, separators=(",", ":")).encode("utf-8")
            key = _pick_partition_key(index=index, key_space=key_space)
            entry: dict[str, Any] = {"partition_key": key, "payload": payload}
            producer.send_async(
                payload_bytes,
                make_callback(entry),
                partition_key=key,
                properties={"kind": "json-demo-async", "source": "pulsar-lab"},
            )
            if interval_ms > 0:
                time.sleep(interval_ms / 1000)
        producer.flush()
        completed.wait(timeout=30.0)
    return results
