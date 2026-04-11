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
