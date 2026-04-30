import pytest

from pulsar_lab.reader import _parse_start_message_id


def test_parse_start_message_id_earliest(monkeypatch):
    import pulsar_lab.reader as reader

    sentinel = object()
    monkeypatch.setattr(reader.pulsar.MessageId, "earliest", sentinel, raising=False)

    assert _parse_start_message_id("earliest") is sentinel


def test_parse_start_message_id_latest(monkeypatch):
    import pulsar_lab.reader as reader

    sentinel = object()
    monkeypatch.setattr(reader.pulsar.MessageId, "latest", sentinel, raising=False)

    assert _parse_start_message_id("latest") is sentinel


def test_parse_start_message_id_ledger_entry_partition(monkeypatch):
    import pulsar_lab.reader as reader

    message_id_ctor = reader.pulsar.MessageId
    message_id_ctor.reset_mock()

    _parse_start_message_id("10:20:3:4")

    message_id_ctor.assert_called_once_with(
        partition=3,
        ledger_id=10,
        entry_id=20,
        batch_index=4,
    )


def test_parse_start_message_id_base64_deserialize(monkeypatch):
    import pulsar_lab.reader as reader

    message_id_ctor = reader.pulsar.MessageId
    message_id_ctor.deserialize.reset_mock()
    decoded_bytes = b"abc123"
    monkeypatch.setattr(reader.base64, "b64decode", lambda value, validate=True: decoded_bytes)

    sentinel = object()
    message_id_ctor.deserialize.return_value = sentinel

    out = _parse_start_message_id("b64:YWJjMTIz")

    assert out is sentinel
    message_id_ctor.deserialize.assert_called_once_with(decoded_bytes)


def test_parse_start_message_id_invalid_format():
    with pytest.raises(ValueError, match="Unsupported start_message_id format"):
        _parse_start_message_id("not-a-valid-id")
