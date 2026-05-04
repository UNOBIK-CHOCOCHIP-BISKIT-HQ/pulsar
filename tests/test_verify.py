from __future__ import annotations

from unittest.mock import MagicMock, patch

import pulsar
import pytest

from pulsar_lab.verify import (
    retention_policy_demo,
    verify_ordering,
)


def test_verify_ordering_invalid_basis() -> None:
    with pytest.raises(ValueError, match="ordering_basis"):
        verify_ordering(
            "pulsar://noop:6650",
            "persistent://t/n/topic",
            subscription="s",
            consumer_name="c",
            consumer_type="exclusive",
            initial_position="earliest",
            max_messages=1,
            timeout_ms=100,
            ordering_basis="other",
        )


def test_message_id_order_tuple_uses_batch_index() -> None:
    from pulsar_lab.verify import _message_id_order_tuple

    class StubMid:
        def ledger_id(self) -> int:
            return 3

        def entry_id(self) -> int:
            return 10

        def batch_index(self) -> int:
            return 2

    msg = MagicMock()
    msg.message_id.return_value = StubMid()
    assert _message_id_order_tuple(msg) == (3, 10, 2)


@patch("pulsar_lab.verify.managed_client")
def test_verify_ordering_message_id_detects_out_of_order(mock_mc: MagicMock) -> None:
    """Broker positions must strictly increase per partition."""

    class FakeMid:
        def __init__(self, ledger: int, entry: int, batch: int = -1) -> None:
            self._ledger, self._entry, self._batch = ledger, entry, batch

        def ledger_id(self) -> int:
            return self._ledger

        def entry_id(self) -> int:
            return self._entry

        def batch_index(self) -> int:
            return self._batch

        def partition(self) -> int:
            return 0

        def __str__(self) -> str:
            return f"{self._ledger}:{self._entry}:0"

    class FakeMsg:
        def __init__(self, ledger: int, entry: int) -> None:
            self._mid = FakeMid(ledger, entry)

        def message_id(self) -> FakeMid:
            return self._mid

        def data(self) -> bytes:
            return b"{}"

        def topic_name(self) -> str:
            return "persistent://a/b/c-partition-0"

    msgs = [FakeMsg(1, 2), FakeMsg(1, 1)]
    consumer = MagicMock()
    consumer.receive.side_effect = msgs + [pulsar.Timeout()]

    client = MagicMock()
    client.subscribe.return_value = consumer
    mock_mc.return_value.__enter__.return_value = client

    out = verify_ordering(
        "pulsar://x:6650",
        "persistent://a/b/c",
        subscription="sub",
        consumer_name="v",
        consumer_type="exclusive",
        initial_position="earliest",
        max_messages=10,
        timeout_ms=100,
        ordering_basis="message_id",
    )
    assert out["ok"] is False
    assert len(out["violations"]) == 1
    assert out["violations"][0]["broker_position"] == [1, 1, -1]


def test_retention_policy_demo_ok(monkeypatch: pytest.MonkeyPatch) -> None:
    class FakeAdmin:
        def __init__(self, *args: object, **kwargs: object) -> None:
            pass

        def ensure_tenant(self, tenant: str) -> None:
            pass

        def ensure_namespace(self, tenant: str, namespace: str) -> None:
            pass

        def set_namespace_retention(
            self, tenant: str, namespace: str, *, time_minutes: int, size_mb: int
        ) -> None:
            self._time = time_minutes
            self._size = size_mb

        def get_namespace_retention(self, tenant: str, namespace: str) -> dict[str, int]:
            return {
                "retentionTimeInMinutes": self._time,
                "retentionSizeInMB": self._size,
            }

    monkeypatch.setattr("pulsar_lab.verify.PulsarAdmin", FakeAdmin)
    result = retention_policy_demo(
        admin_url="http://localhost:8080",
        cluster="standalone",
        tenant="acme",
        namespace="retail",
        time_minutes=30,
        size_mb=128,
    )
    assert result["ok"] is True
    assert result["retention"]["retentionTimeInMinutes"] == 30


def test_retention_policy_demo_mismatch(monkeypatch: pytest.MonkeyPatch) -> None:
    class FakeAdmin:
        def __init__(self, *args: object, **kwargs: object) -> None:
            pass

        def ensure_tenant(self, tenant: str) -> None:
            pass

        def ensure_namespace(self, tenant: str, namespace: str) -> None:
            pass

        def set_namespace_retention(
            self, tenant: str, namespace: str, *, time_minutes: int, size_mb: int
        ) -> None:
            pass

        def get_namespace_retention(self, tenant: str, namespace: str) -> dict[str, int]:
            return {"retentionTimeInMinutes": 1, "retentionSizeInMB": 1}

    monkeypatch.setattr("pulsar_lab.verify.PulsarAdmin", FakeAdmin)
    result = retention_policy_demo(
        admin_url="http://localhost:8080",
        cluster="standalone",
        tenant="acme",
        namespace="retail",
        time_minutes=30,
        size_mb=128,
    )
    assert result["ok"] is False
    assert result["errors"]
