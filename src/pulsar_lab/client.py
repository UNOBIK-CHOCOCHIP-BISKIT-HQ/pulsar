from __future__ import annotations

import logging
from contextlib import contextmanager
from typing import Generator

import pulsar

logger = logging.getLogger("pulsar_lab.client")


@contextmanager
def managed_client(service_url: str) -> Generator[pulsar.Client, None, None]:
    logger.debug("Creating Pulsar client for %s", service_url)
    client = pulsar.Client(service_url)
    try:
        yield client
    finally:
        logger.debug("Closing Pulsar client")
        client.close()
