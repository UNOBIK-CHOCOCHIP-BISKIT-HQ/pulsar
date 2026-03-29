from __future__ import annotations

from pulsar.schema import Float, Record, String


class OrderEvent(Record):
    """Typed event used for JSON-schema producer/consumer demos."""

    order_id = String()
    customer_id = String()
    amount = Float()
    currency = String(default="USD")
    created_at = String()
