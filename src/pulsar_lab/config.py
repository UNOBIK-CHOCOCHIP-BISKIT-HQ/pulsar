from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class PulsarSettings:
    """Runtime configuration sourced from environment variables."""

    service_url: str
    admin_url: str
    cluster: str


DEFAULT_SERVICE_URL = "pulsar://localhost:6650"
DEFAULT_ADMIN_URL = "http://localhost:8080"
DEFAULT_CLUSTER = "standalone"


def load_settings() -> PulsarSettings:
    return PulsarSettings(
        service_url=os.getenv("PULSAR_SERVICE_URL", DEFAULT_SERVICE_URL),
        admin_url=os.getenv("PULSAR_ADMIN_URL", DEFAULT_ADMIN_URL),
        cluster=os.getenv("PULSAR_CLUSTER", DEFAULT_CLUSTER),
    )
