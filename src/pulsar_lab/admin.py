from __future__ import annotations

import logging
from collections.abc import Iterable
from dataclasses import dataclass
from urllib.parse import quote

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

    def _request_with_fallback_paths(
        self,
        method: str,
        paths: Iterable[str],
        *,
        ok_codes: Iterable[int],
        json_body: object | None = None,
    ) -> requests.Response:
        last_exc: PulsarAdminError | None = None
        for path in paths:
            try:
                return self._request(method, path, ok_codes=ok_codes, json_body=json_body)
            except PulsarAdminError as exc:
                last_exc = exc
                # Some Pulsar versions expose different retention endpoints. Only fall back on 404.
                if " failed with 404" not in str(exc):
                    raise
        assert last_exc is not None
        raise last_exc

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

    def set_namespace_retention(self, tenant: str, namespace: str, *, time_minutes: int, size_mb: int) -> None:
        payload = {"retentionTimeInMinutes": time_minutes, "retentionSizeInMB": size_mb}
        self._request_with_fallback_paths(
            "POST",
            (
                f"/admin/v2/namespaces/{tenant}/{namespace}/retention",
                f"/admin/v2/namespaces/{tenant}/{namespace}/retention/setRetention",
            ),
            ok_codes=(204, 200),
            json_body=payload,
        )

    def get_namespace_retention(self, tenant: str, namespace: str) -> dict[str, int] | None:
        try:
            response = self._request_with_fallback_paths(
                "GET",
                (
                    f"/admin/v2/namespaces/{tenant}/{namespace}/retention",
                    f"/admin/v2/namespaces/{tenant}/{namespace}/retention/getRetention",
                ),
                ok_codes=(200,),
            )
        except PulsarAdminError as exc:
            if " failed with 404" in str(exc):
                return None
            raise
        payload = response.json()
        if not isinstance(payload, dict):
            raise PulsarAdminError(f"GET retention returned non-object payload: {payload!r}")
        # Typical keys: retentionTimeInMinutes, retentionSizeInMB
        time_minutes = int(payload.get("retentionTimeInMinutes", -1))
        size_mb = int(payload.get("retentionSizeInMB", -1))
        return {"retentionTimeInMinutes": time_minutes, "retentionSizeInMB": size_mb}

    # ── Broker discovery / load-balancing helpers ─────────────────────────

    def get_active_brokers(self, cluster: str) -> list[str]:
        """Return active brokers as web service addresses (host:port)."""
        response = self._request_with_fallback_paths(
            "GET",
            (
                f"/admin/v2/brokers/{cluster}",
                f"/admin/v2/brokers/{cluster}/getActiveBrokers",
            ),
            ok_codes=(200,),
        )
        payload = response.json()
        if not isinstance(payload, list):
            raise PulsarAdminError(f"GET active brokers returned non-list payload: {payload!r}")
        return [str(x) for x in payload]

    def get_namespace_policies(self, tenant: str, namespace: str) -> dict[str, object]:
        response = self._request_with_fallback_paths(
            "GET",
            (
                f"/admin/v2/namespaces/{tenant}/{namespace}",
                f"/admin/v2/namespaces/{tenant}/{namespace}/getPolicies",
            ),
            ok_codes=(200,),
        )
        payload = response.json()
        if not isinstance(payload, dict):
            raise PulsarAdminError(f"GET namespace policies returned non-object payload: {payload!r}")
        return payload

    def unload_namespace(self, tenant: str, namespace: str) -> None:
        self._request_with_fallback_paths(
            "PUT",
            (
                f"/admin/v2/namespaces/{tenant}/{namespace}/unload",
                f"/admin/v2/namespaces/{tenant}/{namespace}/unload/unloadNamespace",
            ),
            ok_codes=(204, 200),
        )

    def unload_namespace_bundle(
        self,
        tenant: str,
        namespace: str,
        bundle: str,
        *,
        destination_broker: str | None = None,
    ) -> None:
        qp = f"?destinationBroker={quote(destination_broker, safe='')}" if destination_broker else ""
        self._request_with_fallback_paths(
            "PUT",
            (
                f"/admin/v2/namespaces/{tenant}/{namespace}/{bundle}/unload{qp}",
                f"/admin/v2/namespaces/{tenant}/{namespace}/{bundle}/unload/unloadNamespaceBundle{qp}",
            ),
            ok_codes=(204, 200),
        )

    def split_namespace_bundle(
        self,
        tenant: str,
        namespace: str,
        bundle: str,
        *,
        unload_split_bundles: bool = True,
        split_algorithm: str | None = None,
    ) -> None:
        # pulsar-admin exposes this as `--unload`. Different Pulsar versions accept either:
        # - ?unload=true
        # - ?unloadSplitBundles=true
        # We try both.
        algo_qp = f"&splitAlgorithmName={quote(split_algorithm, safe='')}" if split_algorithm else ""
        qp_unload = "true" if unload_split_bundles else "false"

        paths = (
            f"/admin/v2/namespaces/{tenant}/{namespace}/{bundle}/split?unload={qp_unload}{algo_qp}",
            f"/admin/v2/namespaces/{tenant}/{namespace}/{bundle}/split/splitNamespaceBundle?unloadSplitBundles={qp_unload}{algo_qp}",
        )
        self._request_with_fallback_paths(
            "PUT",
            paths,
            ok_codes=(204, 200),
        )

    # ── Topic lookup ──────────────────────────────────────────────────────

    @staticmethod
    def _parse_topic(topic_fqn: str) -> tuple[str, str, str, str]:
        """Parse `persistent://tenant/namespace/topic` into (domain, tenant, namespace, topic)."""
        if "://" not in topic_fqn:
            raise ValueError(f"Invalid topic format (missing scheme): {topic_fqn!r}")
        domain, rest = topic_fqn.split("://", 1)
        parts = rest.split("/", 2)
        if len(parts) != 3 or not all(parts):
            raise ValueError(f"Invalid topic format: {topic_fqn!r}")
        tenant, namespace, topic = parts
        return domain, tenant, namespace, topic

    def lookup_topic(self, topic_fqn: str) -> dict[str, str]:
        """Look up the owner broker for a topic/partition via the broker lookup REST endpoint."""
        domain, tenant, namespace, topic = self._parse_topic(topic_fqn)
        path = f"/lookup/v2/topic/{domain}/{tenant}/{namespace}/{quote(topic, safe='')}/lookupTopicAsync"
        response = self._request("GET", path, ok_codes=(200,))
        try:
            payload = response.json()
        except ValueError:
            payload = response.text.strip()

        # Depending on broker version, this may be a string or an object.
        if isinstance(payload, str):
            return {"brokerUrl": payload}
        if isinstance(payload, dict):
            out: dict[str, str] = {}
            for k in ("brokerUrl", "brokerUrlTls", "httpUrl", "httpUrlTls"):
                v = payload.get(k)
                if isinstance(v, str) and v:
                    out[k] = v
            if out:
                return out
        raise PulsarAdminError(f"Unexpected lookup payload for {topic_fqn!r}: {payload!r}")

    def get_bundle_range(self, topic_fqn: str) -> str:
        domain, tenant, namespace, topic = self._parse_topic(topic_fqn)
        path = f"/lookup/v2/topic/{domain}/{tenant}/{namespace}/{quote(topic, safe='')}/bundle/getNamespaceBundle"
        response = self._request("GET", path, ok_codes=(200,))
        bundle = (response.text or "").strip().strip('"')
        if not bundle:
            raise PulsarAdminError(f"Empty bundle-range response for {topic_fqn!r}")
        return bundle

    # ── Compaction / internal stats ───────────────────────────────────────

    def trigger_topic_compaction(self, topic_fqn: str) -> None:
        domain, tenant, namespace, topic = self._parse_topic(topic_fqn)
        if domain != "persistent":
            raise ValueError("Compaction is only supported for persistent topics in this demo")
        self._request(
            "PUT",
            f"/admin/v2/persistent/{tenant}/{namespace}/{quote(topic, safe='')}/compaction",
            ok_codes=(204, 200, 202),
        )

    def get_topic_compaction_status(self, topic_fqn: str) -> dict[str, object]:
        domain, tenant, namespace, topic = self._parse_topic(topic_fqn)
        if domain != "persistent":
            raise ValueError("Compaction is only supported for persistent topics in this demo")
        response = self._request(
            "GET",
            f"/admin/v2/persistent/{tenant}/{namespace}/{quote(topic, safe='')}/compaction",
            ok_codes=(200,),
        )
        payload = response.json()
        if not isinstance(payload, dict):
            raise PulsarAdminError(f"Compaction status returned non-object payload: {payload!r}")
        return payload

    def get_topic_internal_stats(self, topic_fqn: str) -> dict[str, object]:
        domain, tenant, namespace, topic = self._parse_topic(topic_fqn)
        if domain != "persistent":
            raise ValueError("Internal stats are only supported for persistent topics in this demo")
        response = self._request(
            "GET",
            f"/admin/v2/persistent/{tenant}/{namespace}/{quote(topic, safe='')}/internalStats",
            ok_codes=(200,),
        )
        payload = response.json()
        if not isinstance(payload, dict):
            raise PulsarAdminError(f"Internal stats returned non-object payload: {payload!r}")
        return payload
