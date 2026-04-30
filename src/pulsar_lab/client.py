from __future__ import annotations

import logging
import os
from collections.abc import Generator
from contextlib import contextmanager

import pulsar

logger = logging.getLogger("pulsar_lab.client")


def _client_logger() -> pulsar._pulsar.Logger | None:
    """Build a Pulsar C++ client logger with a sensible default verbosity."""
    level_name = os.getenv("PULSAR_CPP_LOG_LEVEL", "warn").strip().lower()
    if level_name in {"", "off", "none"}:
        return None

    level_map = {
        "debug": pulsar.LoggerLevel.Debug,
        "info": pulsar.LoggerLevel.Info,
        "warn": pulsar.LoggerLevel.Warn,
        "warning": pulsar.LoggerLevel.Warn,
        "error": pulsar.LoggerLevel.Error,
    }
    level = level_map.get(level_name, pulsar.LoggerLevel.Warn)
    try:
        return pulsar.ConsoleLogger(log_level=level)
    except Exception:
        # If logger construction fails, fall back to the client's default logger.
        return None


@contextmanager
def managed_client(service_url: str) -> Generator[pulsar.Client, None, None]:
    logger.debug("Creating Pulsar client for %s", service_url)
    client = pulsar.Client(service_url, logger=_client_logger())
    try:
        yield client
    finally:
        logger.debug("Closing Pulsar client")
        client.close()
