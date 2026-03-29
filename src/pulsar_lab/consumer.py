from __future__ import annotations

import json
from typing import Any

import pulsar

from .models import OrderEvent


_CONSUMER_TYPES: dict[str, pulsar._pulsar.ConsumerType] = {
    "exclusive": pulsar.ConsumerType.Exclusive,
    "shared": pulsar.ConsumerType.Shared,
    "failover": pulsar.ConsumerType.Failover,
    "key_shared": pulsar.ConsumerType.KeyShared,
}

_INITIAL_POSITIONS: dict[str, pulsar._pulsar.InitialPosition] = {
    "latest": pulsar.InitialPosition.Latest,
    "earliest": pulsar.InitialPosition.Earliest,
}


def consume_json_messages(
    service_url: str,
    topic: str,
    *,
    subscription: str,
    consumer_name: str,
    consumer_type: str,
    initial_position: str,
    max_messages: int,
    timeout_ms: int,
) -> list[dict[str, Any]]:
    client = pulsar.Client(service_url)
    consumed: list[dict[str, Any]] = []
    try:
        consumer = client.subscribe(
            topic=topic,
            subscription_name=subscription,
            consumer_name=consumer_name,
            consumer_type=_CONSUMER_TYPES[consumer_type],
            initial_position=_INITIAL_POSITIONS[initial_position],
        )

        while len(consumed) < max_messages:
            try:
                msg = consumer.receive(timeout_millis=timeout_ms)
            except pulsar.Timeout:
                break

            payload_raw = msg.data().decode("utf-8")
            payload: dict[str, Any]
            try:
                payload = json.loads(payload_raw)
            except json.JSONDecodeError:
                payload = {"raw": payload_raw}

            consumed.append(
                {
                    "message_id": str(msg.message_id()),
                    "partition_key": msg.partition_key(),
                    "properties": msg.properties(),
                    "payload": payload,
                }
            )
            consumer.acknowledge(msg)

        return consumed
    finally:
        client.close()


def consume_order_events(
    service_url: str,
    topic: str,
    *,
    subscription: str,
    consumer_name: str,
    max_messages: int,
    timeout_ms: int,
) -> list[dict[str, Any]]:
    client = pulsar.Client(service_url)
    consumed: list[dict[str, Any]] = []
    try:
        consumer = client.subscribe(
            topic=topic,
            subscription_name=subscription,
            consumer_name=consumer_name,
            schema=pulsar.schema.JsonSchema(OrderEvent),
            consumer_type=pulsar.ConsumerType.Shared,
            initial_position=pulsar.InitialPosition.Earliest,
        )

        while len(consumed) < max_messages:
            try:
                msg = consumer.receive(timeout_millis=timeout_ms)
            except pulsar.Timeout:
                break

            event = msg.value()
            consumed.append(
                {
                    "message_id": str(msg.message_id()),
                    "order_id": event.order_id,
                    "customer_id": event.customer_id,
                    "amount": event.amount,
                    "currency": event.currency,
                    "created_at": event.created_at,
                }
            )
            consumer.acknowledge(msg)

        return consumed
    finally:
        client.close()
