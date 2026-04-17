from __future__ import annotations

import json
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
    app = ShowcaseApp(
        repo_root=tmp_path,
        session_root=tmp_path / "artifacts/showcase",
        tenant="acme",
        namespace="retail",
        topic="orders",
        service_url="pulsar://localhost:6650",
        admin_url="http://localhost:8080",
    )
    artifact = tmp_path / "out.json"
    artifact.write_text(json.dumps({"ok": True}), encoding="utf-8")
    app.state = ShowcaseState(
        status="success",
        artifacts={"test_artifact": str(artifact)},
    )
    content, mime = app.artifact_content("test_artifact")
    assert '"ok": true' in content
    assert mime == "application/json"
