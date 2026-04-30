from __future__ import annotations

import base64
import json
import logging
import re
from typing import Any

import pulsar

from .client import managed_client

logger = logging.getLogger("pulsar_lab.reader")


_LEDGER_ENTRY_PARTITION_RE = re.compile(
    r"^\s*(-?\d+):(-?\d+):(-?\d+)(?::(-?\d+))?\s*$"
)


def _parse_start_message_id(raw: str) -> pulsar.MessageId:
    token = raw.strip()
    lowered = token.lower()

    if lowered == "earliest":
        return pulsar.MessageId.earliest
    if lowered == "latest":
        return pulsar.MessageId.latest

    # Support Pulsar textual IDs in the common ledger:entry:partition[:batch] form.
    match = _LEDGER_ENTRY_PARTITION_RE.match(token)
    if match:
        ledger_id = int(match.group(1))
        entry_id = int(match.group(2))
        partition = int(match.group(3))
        batch_index = int(match.group(4)) if match.group(4) is not None else -1
        return pulsar.MessageId(
            partition=partition,
            ledger_id=ledger_id,
            entry_id=entry_id,
            batch_index=batch_index,
        )

    # Also support base64-encoded serialized MessageId bytes.
    # Accept both raw base64 token and b64:<token> for explicitness.
    b64_token = token[4:] if lowered.startswith("b64:") else token
    try:
        decoded = base64.b64decode(b64_token, validate=True)
        return pulsar.MessageId.deserialize(decoded)
    except Exception:
        pass

    raise ValueError(
        "Unsupported start_message_id format. Use earliest/latest, "
        "ledger:entry:partition[:batch], or base64 serialized MessageId."
    )


def read_from_message_id(
    service_url: str,
    topic: str,
    *,
    start_message_id: str = "earliest",
    max_messages: int = 10,
    timeout_ms: int = 5000,
) -> list[dict[str, Any]]:
    start_mid = _parse_start_message_id(start_message_id)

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
                    payload: dict[str, Any] = json.loads(payload_raw)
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
