from __future__ import annotations

import logging
from collections.abc import Iterable
from dataclasses import dataclass

import requests

logger = logging.getLogger("pulsar_lab.admin")


class PulsarAdminError(RuntimeError):
    """Raised when a Pulsar admin operation fails."""


@dataclass(frozen=True)
class BootstrapResult:
    tenant: str
    namespace: str
    topic: str
    partitions: int


class PulsarAdmin:
    def __init__(self, admin_url: str, cluster: str = "standalone", timeout_seconds: int = 10) -> None:
        self.admin_url = admin_url.rstrip("/")
        self.cluster = cluster
        self.timeout_seconds = timeout_seconds

    def _request(
        self,
        method: str,
        path: str,
        *,
        ok_codes: Iterable[int],
        json_body: object | None = None,
    ) -> requests.Response:
        url = f"{self.admin_url}/{path.lstrip('/')}"
        try:
            response = requests.request(
                method=method,
                url=url,
                json=json_body,
                timeout=self.timeout_seconds,
            )
        except requests.RequestException as exc:
            raise PulsarAdminError(f"{method} {url} failed: {exc}") from exc
        if response.status_code not in set(ok_codes):
            detail = response.text.strip() or "no response body"
            raise PulsarAdminError(
                f"{method} {url} failed with {response.status_code}: {detail}"
            )
        return response

    def healthcheck(self) -> bool:
        response = self._request("GET", "/admin/v2/clusters", ok_codes=(200,))
        return response.ok

    def ensure_tenant(self, tenant: str) -> None:
        payload = {
            "allowedClusters": [self.cluster],
            "adminRoles": [],
        }
        self._request(
            "PUT",
            f"/admin/v2/tenants/{tenant}",
            ok_codes=(204, 409),
            json_body=payload,
        )

    def ensure_namespace(self, tenant: str, namespace: str) -> None:
        self._request(
            "PUT",
            f"/admin/v2/namespaces/{tenant}/{namespace}",
            ok_codes=(204, 409),
        )

    def ensure_partitioned_topic(
        self,
        tenant: str,
        namespace: str,
        topic: str,
        partitions: int,
    ) -> None:
        self._request(
            "PUT",
            f"/admin/v2/persistent/{tenant}/{namespace}/{topic}/partitions",
            ok_codes=(204, 409, 412),
            json_body=partitions,
        )

    def bootstrap(self, tenant: str, namespace: str, topic: str, partitions: int) -> BootstrapResult:
        self.ensure_tenant(tenant)
        self.ensure_namespace(tenant, namespace)
        self.ensure_partitioned_topic(tenant, namespace, topic, partitions)
        return BootstrapResult(
            tenant=tenant,
            namespace=namespace,
            topic=f"persistent://{tenant}/{namespace}/{topic}",
            partitions=partitions,
        )

    def get_subscriptions(self, tenant: str, namespace: str, topic: str) -> list[str]:
        response = self._request(
            "GET",
            f"/admin/v2/persistent/{tenant}/{namespace}/{topic}/subscriptions",
            ok_codes=(200, 404),
        )
        return response.json() if response.status_code == 200 else []

    def clear_topic_backlog(self, tenant: str, namespace: str, topic: str) -> int:
        subscriptions = self.get_subscriptions(tenant, namespace, topic)
        cleared = 0
        for sub in subscriptions:
            self._request(
                "POST",
                f"/admin/v2/persistent/{tenant}/{namespace}/{topic}/subscription/{sub}/skip_all",
                ok_codes=(204, 200, 404, 412),
            )
            cleared += 1
        return cleared
