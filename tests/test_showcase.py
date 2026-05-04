from __future__ import annotations

import json
import threading
from pathlib import Path

import pytest

from pulsar_lab.showcase import ShowcaseApp, ShowcaseRunner, ShowcaseState


def test_showcase_preflight_missing_files(tmp_path: Path):
    runner = ShowcaseRunner(
        repo_root=tmp_path,
        session_root=tmp_path / "artifacts/showcase",
        tenant="acme",
        namespace="retail",
        topic="orders",
        service_url="pulsar://localhost:6650",
        admin_url="http://localhost:8080",
    )
    with pytest.raises(RuntimeError, match="missing required files"):
        runner._preflight()


def test_showcase_artifact_content_lookup(tmp_path: Path):
    session_root = tmp_path / "artifacts/showcase"
    session_root.mkdir(parents=True, exist_ok=True)
    app = ShowcaseApp(
        repo_root=tmp_path,
        session_root=session_root,
        tenant="acme",
        namespace="retail",
        topic="orders",
        service_url="pulsar://localhost:6650",
        admin_url="http://localhost:8080",
    )
    artifact = session_root / "out.json"
    artifact.write_text(json.dumps({"ok": True}), encoding="utf-8")
    app.state = ShowcaseState(
        status="success",
        artifacts={"test_artifact": str(artifact)},
    )
    content, mime = app.artifact_content("test_artifact")
    assert '"ok": true' in content
    assert mime == "application/json"


def test_showcase_stage_order_is_deterministic(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    runner = ShowcaseRunner(
        repo_root=tmp_path,
        session_root=tmp_path / "artifacts/showcase",
        tenant="acme",
        namespace="retail",
        topic="orders",
        service_url="pulsar://localhost:6650",
        admin_url="http://localhost:8080",
    )
    state = ShowcaseState()
    lock = threading.Lock()
    calls: list[str] = []

    def _ok(name: str):
        def _inner():
            calls.append(name)
            return {"ok": True}

        return _inner

    monkeypatch.setattr(runner, "_preflight", _ok("_preflight"))
    monkeypatch.setattr(runner, "_bootstrap", _ok("_bootstrap"))
    monkeypatch.setattr(runner, "_json_roundtrip", _ok("_json_roundtrip"))
    monkeypatch.setattr(runner, "_message_persistence", _ok("_message_persistence"))
    monkeypatch.setattr(runner, "_fan_out", _ok("_fan_out"))
    monkeypatch.setattr(runner, "_verify_ordering", _ok("_verify_ordering"))
    monkeypatch.setattr(runner, "_fault_tolerance", _ok("_fault_tolerance"))
    monkeypatch.setattr(runner, "_load_balance", _ok("_load_balance"))
    monkeypatch.setattr(runner, "_durable_subscription", _ok("_durable_subscription"))
    monkeypatch.setattr(runner, "_retention_policy", _ok("_retention_policy"))
    monkeypatch.setattr(runner, "_typed_schema_path", _ok("_typed_schema_path"))
    monkeypatch.setattr(runner, "_capstone_produce", _ok("_capstone_produce"))
    monkeypatch.setattr(runner, "_flight_replay", _ok("_flight_replay"))
    monkeypatch.setattr(runner, "_schema_risk", _ok("_schema_risk"))
    monkeypatch.setattr(runner, "_slo_eval", _ok("_slo_eval"))
    monkeypatch.setattr(runner, "_write_report", _ok("_write_report"))

    runner.run(state, lock)
    assert state.status == "success"
    assert [s.name for s in state.stages] == [
        "preflight",
        "bootstrap",
        "json_roundtrip",
        "message_persistence",
        "fan_out",
        "verify_ordering",
        "fault_tolerance",
        "load_balance",
        "durable_subscription",
        "retention_policy",
        "typed_schema_path",
        "capstone_produce",
        "flight_replay",
        "schema_risk_scan",
        "slo_guardrail_eval",
        "final_summary",
    ]
    assert calls == [
        "_preflight",
        "_bootstrap",
        "_json_roundtrip",
        "_message_persistence",
        "_fan_out",
        "_verify_ordering",
        "_fault_tolerance",
        "_load_balance",
        "_durable_subscription",
        "_retention_policy",
        "_typed_schema_path",
        "_capstone_produce",
        "_flight_replay",
        "_schema_risk",
        "_slo_eval",
        "_write_report",
    ]



def test_showcase_failure_sets_recovery_actions(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    runner = ShowcaseRunner(
        repo_root=tmp_path,
        session_root=tmp_path / "artifacts/showcase",
        tenant="acme",
        namespace="retail",
        topic="orders",
        service_url="pulsar://localhost:6650",
        admin_url="http://localhost:8080",
    )
    state = ShowcaseState()
    lock = threading.Lock()

    def _fail():
        raise RuntimeError("boom")

    monkeypatch.setattr(runner, "_preflight", _fail)
    runner.run(state, lock)

    assert state.status == "failed"
    assert state.error == "boom"
    assert state.recovery_actions


def test_showcase_artifact_content_rejects_outside_session_root(tmp_path: Path):
    app = ShowcaseApp(
        repo_root=tmp_path,
        session_root=tmp_path / "artifacts/showcase",
        tenant="acme",
        namespace="retail",
        topic="orders",
        service_url="pulsar://localhost:6650",
        admin_url="http://localhost:8080",
    )
    outside = tmp_path / "outside.txt"
    outside.write_text("secret", encoding="utf-8")
    app.state = ShowcaseState(
        status="success",
        artifacts={"bad_artifact": str(outside)},
    )
    with pytest.raises(PermissionError, match="outside session root"):
        app.artifact_content("bad_artifact")
