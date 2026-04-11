from __future__ import annotations

import json
import logging
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

logger = logging.getLogger("pulsar_lab.schema_risk")


_CRITICALITY_WEIGHT = {
    "high": 5,
    "medium": 3,
    "low": 1,
}


@dataclass(frozen=True)
class SchemaChangeSet:
    added_fields: list[str]
    removed_fields: list[str]
    type_changed_fields: list[str]
    required_removed: list[str]
    required_added: list[str]


@dataclass(frozen=True)
class ConsumerImpact:
    consumer: str
    criticality: str
    impacted_fields: list[str]
    risk_score: int


@dataclass(frozen=True)
class SchemaRiskReport:
    summary_risk_score: int
    risk_level: str
    change_set: SchemaChangeSet
    impacted_consumers: list[ConsumerImpact]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _load_json(path: str | Path) -> dict[str, Any]:
    with Path(path).open("r", encoding="utf-8") as fh:
        return json.load(fh)


def _is_avro_schema(schema: dict[str, Any]) -> bool:
    return schema.get("type") == "record" and "fields" in schema


def _avro_schema_fields(schema: dict[str, Any]) -> dict[str, str]:
    fields: dict[str, str] = {}
    for f in schema.get("fields", []):
        name = str(f.get("name", ""))
        ftype = f.get("type", "null")
        if isinstance(ftype, list):
            ftype = "|".join(str(t) for t in sorted(ftype))
        elif isinstance(ftype, dict):
            ftype = str(ftype.get("type", "object"))
        fields[name] = str(ftype)
    return fields


def _schema_fields(schema: dict[str, Any]) -> dict[str, str]:
    if _is_avro_schema(schema):
        return _avro_schema_fields(schema)
    properties = schema.get("properties", {})
    fields: dict[str, str] = {}
    for name, cfg in properties.items():
        field_type = cfg.get("type", "object")
        if isinstance(field_type, list):
            field_type = "|".join(sorted(field_type))
        fields[name] = str(field_type)
    return fields


def _required(schema: dict[str, Any]) -> set[str]:
    if _is_avro_schema(schema):
        required: set[str] = set()
        for f in schema.get("fields", []):
            name = str(f.get("name", ""))
            ftype = f.get("type", "null")
            if isinstance(ftype, list) and "null" in ftype:
                continue
            required.add(name)
        return required
    return set(schema.get("required", []))


def _compute_change_set(old_schema: dict[str, Any], new_schema: dict[str, Any]) -> SchemaChangeSet:
    old_fields = _schema_fields(old_schema)
    new_fields = _schema_fields(new_schema)

    old_required = _required(old_schema)
    new_required = _required(new_schema)

    old_keys = set(old_fields)
    new_keys = set(new_fields)

    added = sorted(new_keys - old_keys)
    removed = sorted(old_keys - new_keys)
    type_changed = sorted(
        field for field in old_keys & new_keys if old_fields[field] != new_fields[field]
    )

    required_removed = sorted(old_required - new_required)
    required_added = sorted(new_required - old_required)

    return SchemaChangeSet(
        added_fields=added,
        removed_fields=removed,
        type_changed_fields=type_changed,
        required_removed=required_removed,
        required_added=required_added,
    )


def _impact_for_consumer(change_set: SchemaChangeSet, consumer_cfg: dict[str, Any]) -> ConsumerImpact:
    name = str(consumer_cfg.get("name", "unknown"))
    criticality = str(consumer_cfg.get("criticality", "medium")).lower()
    fields = set(consumer_cfg.get("fields", []))
    required_fields = set(consumer_cfg.get("required_fields", []))

    impacted = set(change_set.removed_fields) | set(change_set.type_changed_fields)
    impacted = impacted & fields

    score = 0
    for field in sorted(impacted):
        base = _CRITICALITY_WEIGHT.get(criticality, 2)
        if field in required_fields:
            base += 4
        if field in change_set.type_changed_fields:
            base += 2
        score += base

    # Required additions can still introduce risk for strict deserializers.
    for field in sorted(set(change_set.required_added) & fields):
        score += _CRITICALITY_WEIGHT.get(criticality, 2)

    return ConsumerImpact(
        consumer=name,
        criticality=criticality,
        impacted_fields=sorted(impacted),
        risk_score=score,
    )


def _risk_level(score: int) -> str:
    if score >= 30:
        return "critical"
    if score >= 18:
        return "high"
    if score >= 8:
        return "medium"
    return "low"


def scan_schema_risk(
    *,
    old_schema_path: str | Path,
    new_schema_path: str | Path,
    registry_path: str | Path,
    registry_version: str | None = None,
) -> SchemaRiskReport:
    old_schema = _load_json(old_schema_path)
    new_schema = _load_json(new_schema_path)
    registry = _load_json(registry_path)

    change_set = _compute_change_set(old_schema=old_schema, new_schema=new_schema)

    consumers_cfg = registry.get("consumers", [])
    if registry_version is not None:
        filtered = []
        for cfg in consumers_cfg:
            versions = cfg.get("schema_versions", [])
            if not versions or registry_version in versions:
                filtered.append(cfg)
        consumers_cfg = filtered
    impacts = [_impact_for_consumer(change_set=change_set, consumer_cfg=cfg) for cfg in consumers_cfg]

    score = sum(item.risk_score for item in impacts)
    # Penalize broad incompatible change even when registry is incomplete.
    score += len(change_set.removed_fields) * 4
    score += len(change_set.type_changed_fields) * 3

    return SchemaRiskReport(
        summary_risk_score=score,
        risk_level=_risk_level(score),
        change_set=change_set,
        impacted_consumers=impacts,
    )


def render_schema_risk_markdown(report: SchemaRiskReport) -> str:
    lines = [
        "# Schema Risk Report",
        "",
        f"- Risk score: **{report.summary_risk_score}**",
        f"- Risk level: **{report.risk_level.upper()}**",
        "",
        "## Change Set",
        f"- Added fields: {', '.join(report.change_set.added_fields) or 'none'}",
        f"- Removed fields: {', '.join(report.change_set.removed_fields) or 'none'}",
        f"- Type changed: {', '.join(report.change_set.type_changed_fields) or 'none'}",
        f"- Required removed: {', '.join(report.change_set.required_removed) or 'none'}",
        f"- Required added: {', '.join(report.change_set.required_added) or 'none'}",
        "",
        "## Downstream Blast Radius",
        "| Consumer | Criticality | Risk Score | Impacted Fields |",
        "|---|---|---:|---|",
    ]

    for impact in report.impacted_consumers:
        lines.append(
            f"| {impact.consumer} | {impact.criticality} | {impact.risk_score} | "
            f"{', '.join(impact.impacted_fields) or 'none'} |"
        )

    return "\n".join(lines) + "\n"
