from __future__ import annotations

import logging
from typing import Any

import pulsar

from .client import managed_client

logger = logging.getLogger("pulsar_lab.reader")


def read_from_message_id(
    service_url: str,
    topic: str,
    *,
    start_message_id: str = "earliest",
    max_messages: int = 10,
    timeout_ms: int = 5000,
) -> list[dict[str, Any]]:
    if start_message_id == "earliest":
        start_mid = pulsar.MessageId.earliest
    elif start_message_id == "latest":
        start_mid = pulsar.MessageId.latest
    else:
        start_mid = pulsar.MessageId.earliest
        logger.warning("Custom message ID %r not supported, using earliest", start_message_id)

    messages: list[dict[str, Any]] = []
    with managed_client(service_url) as client:
        reader = client.create_reader(
            topic=topic,
            start_message_id=start_mid,
        )
        try:
            while len(messages) < max_messages:
                try:
                    msg = reader.read_next(timeout_millis=timeout_ms)
                except pulsar.Timeout:
                    break
                payload_raw = msg.data().decode("utf-8")
                try:
                    import json
                    payload = json.loads(payload_raw)
                except Exception:
                    payload = {"raw": payload_raw}
                messages.append({
                    "message_id": str(msg.message_id()),
                    "partition_key": msg.partition_key(),
                    "properties": msg.properties(),
                    "payload": payload,
                })
        finally:
            reader.close()
    return messages
