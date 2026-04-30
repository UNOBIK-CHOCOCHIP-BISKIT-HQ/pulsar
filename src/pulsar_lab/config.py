from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class PulsarSettings:
    """Runtime configuration sourced from file + environment variables."""

    service_url: str
    admin_url: str
    cluster: str


DEFAULT_SERVICE_URL = "pulsar://localhost:6650"
DEFAULT_ADMIN_URL = "http://localhost:8080"
DEFAULT_CLUSTER = "standalone"

_CONFIG_FILENAME = Path("configs/settings.json")
_HOME_CONFIG = Path.home() / ".pulsar-lab" / "settings.json"

logger = logging.getLogger("pulsar_lab.config")


def resolve_config_path() -> Path:
    """Choose local repo config when possible, otherwise user home config."""
    return _CONFIG_FILENAME if _CONFIG_FILENAME.parent.exists() else _HOME_CONFIG


def _load_file_settings(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        logger.warning("Failed to load config file %s: %s", path, exc)
        return {}
    if not isinstance(payload, dict):
        logger.warning("Ignoring invalid config file %s (expected JSON object)", path)
        return {}
    return payload


def _get_str(config: dict[str, Any], key: str, default: str) -> str:
    value = config.get(key, default)
    return value if isinstance(value, str) and value.strip() else default


def load_settings() -> PulsarSettings:
    path = resolve_config_path()
    file_cfg = _load_file_settings(path)

    # Precedence: env vars > config file > baked defaults.
    return PulsarSettings(
        service_url=os.getenv("PULSAR_SERVICE_URL", _get_str(file_cfg, "service_url", DEFAULT_SERVICE_URL)),
        admin_url=os.getenv("PULSAR_ADMIN_URL", _get_str(file_cfg, "admin_url", DEFAULT_ADMIN_URL)),
        cluster=os.getenv("PULSAR_CLUSTER", _get_str(file_cfg, "cluster", DEFAULT_CLUSTER)),
    )
