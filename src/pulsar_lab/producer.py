from __future__ import annotations

import json
import random
import time
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

import pulsar

from .models import OrderEvent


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
    client = pulsar.Client(service_url)
    produced: list[dict[str, Any]] = []
    try:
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
    finally:
        client.close()


def produce_order_events(
    service_url: str,
    topic: str,
    *,
    count: int,
    interval_ms: int,
) -> list[dict[str, Any]]:
    client = pulsar.Client(service_url)
    produced: list[dict[str, Any]] = []
    try:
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
    finally:
        client.close()
