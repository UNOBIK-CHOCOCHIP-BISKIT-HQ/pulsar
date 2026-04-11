from __future__ import annotations

import json
import logging
import warnings
from typing import Any

import pulsar

from .client import managed_client
from .models import OrderEvent

logger = logging.getLogger("pulsar_lab.consumer")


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
    retry_enable: bool = False,
) -> list[dict[str, Any]]:
    consumed: list[dict[str, Any]] = []
    with managed_client(service_url) as client:
        subscribe_kwargs: dict[str, Any] = dict(
            topic=topic,
            subscription_name=subscription,
            consumer_name=consumer_name,
            consumer_type=_CONSUMER_TYPES[consumer_type],
            initial_position=_INITIAL_POSITIONS[initial_position],
        )
        if retry_enable:
            subscribe_kwargs["retry_enable"] = True
        consumer = client.subscribe(**subscribe_kwargs)

        while len(consumed) < max_messages:
            try:
                msg = consumer.receive(timeout_millis=timeout_ms)
            except pulsar.Timeout:
                break

            payload_raw = msg.data().decode("utf-8")
            payload: dict[str, Any]
            try:
                payload = json.loads(payload_raw)
            except json.JSONDecodeError as exc:
                warnings.warn(
                    f"Failed to decode message {msg.message_id()} as JSON: {exc}",
                    stacklevel=2,
                )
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


def consume_order_events(
    service_url: str,
    topic: str,
    *,
    subscription: str,
    consumer_name: str,
    max_messages: int,
    timeout_ms: int,
) -> list[dict[str, Any]]:
    consumed: list[dict[str, Any]] = []
    with managed_client(service_url) as client:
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

            try:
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
            except Exception as exc:
                logger.warning("Failed to process order event %s: %s", msg.message_id(), exc)
                consumer.negative_acknowledge(msg)
                continue

    return consumed


def consume_with_dlt(
    service_url: str,
    topic: str,
    *,
    subscription: str,
    consumer_name: str,
    max_messages: int,
    timeout_ms: int,
    dlt_topic: str | None = None,
    max_redeliver_count: int = 3,
) -> dict[str, Any]:
    consumed: list[dict[str, Any]] = []
    effective_dlt = dlt_topic or f"{topic}-DLT"
    with managed_client(service_url) as client:
        consumer = client.subscribe(
            topic=topic,
            subscription_name=subscription,
            consumer_name=consumer_name,
            consumer_type=pulsar.ConsumerType.Shared,
            dead_letter_policy=pulsar.ConsumerDeadLetterPolicy(
                dead_letter_topic=effective_dlt,
                max_redeliver_count=max_redeliver_count,
            ),
        )
        while len(consumed) < max_messages:
            try:
                msg = consumer.receive(timeout_millis=timeout_ms)
            except pulsar.Timeout:
                break
            payload_raw = msg.data().decode("utf-8")
            try:
                payload = json.loads(payload_raw)
            except json.JSONDecodeError as exc:
                warnings.warn(f"Failed to decode message {msg.message_id()} as JSON: {exc}", stacklevel=2)
                payload = {"raw": payload_raw}
            consumed.append({
                "message_id": str(msg.message_id()),
                "partition_key": msg.partition_key(),
                "properties": msg.properties(),
                "payload": payload,
            })
            consumer.acknowledge(msg)
    return {"consumed": consumed, "dlt_topic": effective_dlt, "max_redeliver_count": max_redeliver_count}


def consume_multi_topic(
    service_url: str,
    topics: list[str],
    *,
    subscription: str,
    consumer_name: str,
    consumer_type: str,
    max_messages: int,
    timeout_ms: int,
) -> list[dict[str, Any]]:
    consumed: list[dict[str, Any]] = []
    with managed_client(service_url) as client:
        consumer = client.subscribe(
            topic=topics,
            subscription_name=subscription,
            consumer_name=consumer_name,
            consumer_type=_CONSUMER_TYPES[consumer_type],
        )
        while len(consumed) < max_messages:
            try:
                msg = consumer.receive(timeout_millis=timeout_ms)
            except pulsar.Timeout:
                break
            payload_raw = msg.data().decode("utf-8")
            try:
                payload = json.loads(payload_raw)
            except json.JSONDecodeError as exc:
                warnings.warn(f"Failed to decode message {msg.message_id()} as JSON: {exc}", stacklevel=2)
                payload = {"raw": payload_raw}
            consumed.append({
                "message_id": str(msg.message_id()),
                "topic": msg.topic_name() if hasattr(msg, "topic_name") else "",
                "partition_key": msg.partition_key(),
                "properties": msg.properties(),
                "payload": payload,
            })
            consumer.acknowledge(msg)
    return consumed
