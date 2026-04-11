import json
import pytest
from pulsar_lab.capstone.schema_risk import (
    _compute_change_set, scan_schema_risk, render_schema_risk_markdown,
    _avro_schema_fields, _is_avro_schema,
)

OLD_SCHEMA = {
    "properties": {
        "order_id": {"type": "string"},
        "amount": {"type": "number"},
        "status": {"type": "string"},
    },
    "required": ["order_id", "amount"],
}
NEW_SCHEMA = {
    "properties": {
        "order_id": {"type": "string"},
        "amount": {"type": "integer"},
        "created_at": {"type": "string"},
    },
    "required": ["order_id", "amount", "created_at"],
}
REGISTRY = {"consumers": [{"name": "svc-a", "criticality": "high", "fields": ["order_id", "amount", "status"]}]}


def test_compute_change_set_added():
    cs = _compute_change_set(OLD_SCHEMA, NEW_SCHEMA)
    assert "created_at" in cs.added_fields
    assert "status" in cs.removed_fields
    assert "amount" in cs.type_changed_fields


def test_scan_schema_risk(tmp_path):
    old_p = tmp_path / "old.json"
    new_p = tmp_path / "new.json"
    reg_p = tmp_path / "registry.json"
    old_p.write_text(json.dumps(OLD_SCHEMA))
    new_p.write_text(json.dumps(NEW_SCHEMA))
    reg_p.write_text(json.dumps(REGISTRY))
    report = scan_schema_risk(old_schema_path=old_p, new_schema_path=new_p, registry_path=reg_p)
    assert report.summary_risk_score > 0
    assert report.risk_level in ("low", "medium", "high", "critical")


def test_render_markdown(tmp_path):
    old_p = tmp_path / "old.json"
    new_p = tmp_path / "new.json"
    reg_p = tmp_path / "registry.json"
    old_p.write_text(json.dumps(OLD_SCHEMA))
    new_p.write_text(json.dumps(NEW_SCHEMA))
    reg_p.write_text(json.dumps(REGISTRY))
    report = scan_schema_risk(old_schema_path=old_p, new_schema_path=new_p, registry_path=reg_p)
    md = render_schema_risk_markdown(report)
    assert "# Schema Risk Report" in md
    assert "svc-a" in md


def test_avro_schema_fields():
    schema = {"type": "record", "name": "Order", "fields": [
        {"name": "id", "type": "string"},
        {"name": "amount", "type": ["null", "float"]},
    ]}
    assert _is_avro_schema(schema)
    fields = _avro_schema_fields(schema)
    assert fields["id"] == "string"
    assert "null" in fields["amount"]


def test_registry_version_filtering(tmp_path):
    registry = {"consumers": [
        {"name": "v1-consumer", "criticality": "high", "fields": ["amount"], "schema_versions": ["v1"]},
        {"name": "v2-consumer", "criticality": "low", "fields": ["amount"], "schema_versions": ["v2"]},
        {"name": "all-consumer", "criticality": "medium", "fields": ["amount"]},
    ]}
    old_p = tmp_path / "old.json"
    new_p = tmp_path / "new.json"
    reg_p = tmp_path / "registry.json"
    old_p.write_text(json.dumps(OLD_SCHEMA))
    new_p.write_text(json.dumps(NEW_SCHEMA))
    reg_p.write_text(json.dumps(registry))
    report = scan_schema_risk(old_schema_path=old_p, new_schema_path=new_p,
                               registry_path=reg_p, registry_version="v1")
    consumer_names = [c.consumer for c in report.impacted_consumers]
    assert "v1-consumer" in consumer_names
    assert "v2-consumer" not in consumer_names
    assert "all-consumer" in consumer_names
