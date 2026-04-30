import json
from pathlib import Path

from pulsar_lab.config import (
    DEFAULT_ADMIN_URL,
    DEFAULT_CLUSTER,
    DEFAULT_SERVICE_URL,
    load_settings,
    resolve_config_path,
)


def _clear_env(monkeypatch):
    monkeypatch.delenv("PULSAR_SERVICE_URL", raising=False)
    monkeypatch.delenv("PULSAR_ADMIN_URL", raising=False)
    monkeypatch.delenv("PULSAR_CLUSTER", raising=False)


def test_load_settings_defaults(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    _clear_env(monkeypatch)

    settings = load_settings()

    assert settings.service_url == DEFAULT_SERVICE_URL
    assert settings.admin_url == DEFAULT_ADMIN_URL
    assert settings.cluster == DEFAULT_CLUSTER


def test_load_settings_from_local_config_file(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    _clear_env(monkeypatch)

    cfg_dir = tmp_path / "configs"
    cfg_dir.mkdir(parents=True)
    (cfg_dir / "settings.json").write_text(
        json.dumps(
            {
                "service_url": "pulsar://config-file:6650",
                "admin_url": "http://config-file:8080",
                "cluster": "lab-cluster",
            }
        ),
        encoding="utf-8",
    )

    settings = load_settings()

    assert settings.service_url == "pulsar://config-file:6650"
    assert settings.admin_url == "http://config-file:8080"
    assert settings.cluster == "lab-cluster"


def test_env_overrides_config_file(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)

    cfg_dir = tmp_path / "configs"
    cfg_dir.mkdir(parents=True)
    (cfg_dir / "settings.json").write_text(
        json.dumps(
            {
                "service_url": "pulsar://config-file:6650",
                "admin_url": "http://config-file:8080",
                "cluster": "lab-cluster",
            }
        ),
        encoding="utf-8",
    )

    monkeypatch.setenv("PULSAR_SERVICE_URL", "pulsar://env:6650")
    monkeypatch.setenv("PULSAR_ADMIN_URL", "http://env:8080")
    monkeypatch.setenv("PULSAR_CLUSTER", "env-cluster")

    settings = load_settings()

    assert settings.service_url == "pulsar://env:6650"
    assert settings.admin_url == "http://env:8080"
    assert settings.cluster == "env-cluster"


def test_resolve_config_path_prefers_local_configs_dir(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)

    (tmp_path / "configs").mkdir(parents=True)

    path = resolve_config_path()

    assert path == Path("configs/settings.json")
