from unittest.mock import MagicMock

from pulsar_lab.client import _client_logger, managed_client


class _Levels:
    Debug = "debug"
    Info = "info"
    Warn = "warn"
    Error = "error"


def test_client_logger_off_returns_none(monkeypatch):
    import pulsar_lab.client as client_mod

    monkeypatch.setenv("PULSAR_CPP_LOG_LEVEL", "off")
    assert _client_logger() is None


def test_client_logger_warn_default(monkeypatch):
    import pulsar_lab.client as client_mod

    captured = {}

    def fake_console_logger(*, log_level):
        captured["level"] = log_level
        return {"logger": "ok"}

    monkeypatch.delenv("PULSAR_CPP_LOG_LEVEL", raising=False)
    monkeypatch.setattr(client_mod.pulsar, "ConsoleLogger", fake_console_logger, raising=False)
    monkeypatch.setattr(client_mod.pulsar, "LoggerLevel", _Levels, raising=False)

    logger_obj = _client_logger()

    assert logger_obj == {"logger": "ok"}
    assert captured["level"] == _Levels.Warn


def test_managed_client_closes_and_passes_logger(monkeypatch):
    import pulsar_lab.client as client_mod

    fake_client = MagicMock()
    captured = {}

    def fake_client_ctor(service_url, logger=None):
        captured["service_url"] = service_url
        captured["logger"] = logger
        return fake_client

    monkeypatch.setattr(client_mod, "_client_logger", lambda: "logger-instance")
    monkeypatch.setattr(client_mod.pulsar, "Client", fake_client_ctor, raising=False)

    with managed_client("pulsar://localhost:6650") as client:
        assert client is fake_client

    assert captured["service_url"] == "pulsar://localhost:6650"
    assert captured["logger"] == "logger-instance"
    fake_client.close.assert_called_once()
