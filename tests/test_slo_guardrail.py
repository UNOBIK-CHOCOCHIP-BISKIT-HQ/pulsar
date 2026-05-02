import json

import pytest

from pulsar_lab.capstone.slo_guardrail import (
    PIDGuardrailController,
    SLOGuardrailController,
    SLOTargets,
    SnapshotStore,
    SystemSnapshot,
)

TARGETS = SLOTargets(max_p99_latency_ms=200.0, max_backlog=1000, max_error_rate=0.05)


def test_allow():
    c = SLOGuardrailController(targets=TARGETS)
    snap = SystemSnapshot(p99_latency_ms=50.0, backlog=100, error_rate=0.001)
    d = c.decide(snap)
    assert d.action == "allow"


def test_throttle():
    c = SLOGuardrailController(targets=TARGETS, soft_limit_ratio=0.8)
    snap = SystemSnapshot(p99_latency_ms=180.0, backlog=900, error_rate=0.04)
    d = c.decide(snap)
    assert d.action == "throttle"
    assert d.throttle_multiplier > 1.0


def test_reject():
    c = SLOGuardrailController(targets=TARGETS)
    snap = SystemSnapshot(p99_latency_ms=250.0, backlog=1200, error_rate=0.06)
    d = c.decide(snap)
    assert d.action == "reject"


def test_pid_progression():
    c = PIDGuardrailController(targets=TARGETS, soft_limit_ratio=0.5)
    healthy = SystemSnapshot(p99_latency_ms=30.0, backlog=50, error_rate=0.001)
    stressed = SystemSnapshot(p99_latency_ms=160.0, backlog=800, error_rate=0.04)
    breached = SystemSnapshot(p99_latency_ms=210.0, backlog=1100, error_rate=0.06)
    d1 = c.decide(healthy)
    c.decide(stressed)
    d3 = c.decide(breached)
    assert d1.action in ("allow", "throttle")
    assert d3.action == "reject"


def test_snapshot_store_from_path(tmp_path):
    data = [{"p99_latency_ms": 50, "backlog": 100, "error_rate": 0.01}]
    p = tmp_path / "snaps.json"
    p.write_text(json.dumps(data))
    store = SnapshotStore.from_path(str(p))
    assert len(store) == 1
    assert list(store)[0].p99_latency_ms == 50.0


def test_targets_validation():
    for kwargs in [
        {"max_p99_latency_ms": 0.0, "max_backlog": 1000, "max_error_rate": 0.05},
        {"max_p99_latency_ms": 200.0, "max_backlog": 0, "max_error_rate": 0.05},
        {"max_p99_latency_ms": 200.0, "max_backlog": 1000, "max_error_rate": 0.0},
    ]:
        with pytest.raises(ValueError):
            SLOTargets(**kwargs)
