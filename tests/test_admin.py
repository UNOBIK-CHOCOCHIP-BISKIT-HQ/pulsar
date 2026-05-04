import pytest
import responses as resp_lib

from pulsar_lab.admin import BootstrapResult, PulsarAdmin, PulsarAdminError


@resp_lib.activate
def test_healthcheck_ok():
    resp_lib.add(resp_lib.GET, "http://localhost:8080/admin/v2/clusters", json=["standalone"], status=200)
    admin = PulsarAdmin(admin_url="http://localhost:8080")
    assert admin.healthcheck() is True


@resp_lib.activate
def test_healthcheck_error():
    resp_lib.add(resp_lib.GET, "http://localhost:8080/admin/v2/clusters", status=500, body="error")
    admin = PulsarAdmin(admin_url="http://localhost:8080")
    with pytest.raises(PulsarAdminError):
        admin.healthcheck()


@resp_lib.activate
def test_ensure_tenant():
    resp_lib.add(resp_lib.PUT, "http://localhost:8080/admin/v2/tenants/acme", status=204)
    admin = PulsarAdmin(admin_url="http://localhost:8080")
    admin.ensure_tenant("acme")


@resp_lib.activate
def test_ensure_namespace():
    resp_lib.add(resp_lib.PUT, "http://localhost:8080/admin/v2/namespaces/acme/retail", status=204)
    admin = PulsarAdmin(admin_url="http://localhost:8080")
    admin.ensure_namespace("acme", "retail")


@resp_lib.activate
def test_bootstrap():
    resp_lib.add(resp_lib.PUT, "http://localhost:8080/admin/v2/tenants/acme", status=204)
    resp_lib.add(resp_lib.PUT, "http://localhost:8080/admin/v2/namespaces/acme/retail", status=204)
    resp_lib.add(resp_lib.PUT, "http://localhost:8080/admin/v2/persistent/acme/retail/orders/partitions", status=204)
    admin = PulsarAdmin(admin_url="http://localhost:8080")
    result = admin.bootstrap("acme", "retail", "orders", 4)
    assert isinstance(result, BootstrapResult)
    assert result.topic == "persistent://acme/retail/orders"


@resp_lib.activate
def test_set_namespace_retention_primary_endpoint():
    resp_lib.add(
        resp_lib.POST,
        "http://localhost:8080/admin/v2/namespaces/acme/retail/retention",
        status=204,
    )
    admin = PulsarAdmin(admin_url="http://localhost:8080")
    admin.set_namespace_retention("acme", "retail", time_minutes=60, size_mb=512)


@resp_lib.activate
def test_set_namespace_retention_fallback_endpoint():
    resp_lib.add(
        resp_lib.POST,
        "http://localhost:8080/admin/v2/namespaces/acme/retail/retention",
        status=404,
        body="not found",
    )
    resp_lib.add(
        resp_lib.POST,
        "http://localhost:8080/admin/v2/namespaces/acme/retail/retention/setRetention",
        status=204,
    )
    admin = PulsarAdmin(admin_url="http://localhost:8080")
    admin.set_namespace_retention("acme", "retail", time_minutes=10, size_mb=100)


@resp_lib.activate
def test_get_namespace_retention_parses_payload():
    resp_lib.add(
        resp_lib.GET,
        "http://localhost:8080/admin/v2/namespaces/acme/retail/retention",
        status=200,
        json={"retentionTimeInMinutes": 10, "retentionSizeInMB": 100},
    )
    admin = PulsarAdmin(admin_url="http://localhost:8080")
    assert admin.get_namespace_retention("acme", "retail") == {"retentionTimeInMinutes": 10, "retentionSizeInMB": 100}


@resp_lib.activate
def test_get_namespace_retention_fallback_endpoint():
    resp_lib.add(
        resp_lib.GET,
        "http://localhost:8080/admin/v2/namespaces/acme/retail/retention",
        status=404,
        body="not found",
    )
    resp_lib.add(
        resp_lib.GET,
        "http://localhost:8080/admin/v2/namespaces/acme/retail/retention/getRetention",
        status=200,
        json={"retentionTimeInMinutes": -1, "retentionSizeInMB": -1},
    )
    admin = PulsarAdmin(admin_url="http://localhost:8080")
    assert admin.get_namespace_retention("acme", "retail") == {"retentionTimeInMinutes": -1, "retentionSizeInMB": -1}
