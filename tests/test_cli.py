import json

import pytest
from click.testing import CliRunner

from pulsar_lab.cli import cli


@pytest.fixture
def runner():
    return CliRunner()


def test_schema_risk_scan(runner, tmp_path):
    old_schema = {"properties": {"id": {"type": "string"}}, "required": ["id"]}
    new_schema = {"properties": {"id": {"type": "string"}, "extra": {"type": "string"}}}
    registry = {"consumers": []}
    old_p = tmp_path / "old.json"
    new_p = tmp_path / "new.json"
    reg_p = tmp_path / "reg.json"
    old_p.write_text(json.dumps(old_schema))
    new_p.write_text(json.dumps(new_schema))
    reg_p.write_text(json.dumps(registry))
    result = runner.invoke(cli, [
        "schema-risk-scan",
        "--old-schema", str(old_p),
        "--new-schema", str(new_p),
        "--registry", str(reg_p),
    ])
    assert result.exit_code == 0
    data = json.loads(result.output)
    assert "summary_risk_score" in data


def test_slo_guardrail_eval(runner, tmp_path):
    snaps = [{"p99_latency_ms": 50, "backlog": 100, "error_rate": 0.001}]
    snap_p = tmp_path / "snaps.json"
    snap_p.write_text(json.dumps(snaps))
    result = runner.invoke(cli, ["slo-guardrail-eval", "--snapshot-file", str(snap_p)])
    assert result.exit_code == 0
    data = json.loads(result.output)
    assert data["status"] == "ok"
    assert data["targets"]["max_p99_latency_ms"] == 200.0
    assert len(data["decisions"]) == 1


def test_flight_replay_missing_file(runner):
    result = runner.invoke(cli, ["flight-replay", "--record-file", "/nonexistent/file.jsonl"])
    assert result.exit_code != 0


def test_log_level_flag(runner, tmp_path):
    snaps = [{"p99_latency_ms": 50, "backlog": 100, "error_rate": 0.001}]
    snap_p = tmp_path / "snaps.json"
    snap_p.write_text(json.dumps(snaps))
    result = runner.invoke(cli, ["--log-level", "DEBUG", "slo-guardrail-eval",
                                  "--snapshot-file", str(snap_p)])
    assert result.exit_code == 0


def test_showcase_dry_run(runner):
    result = runner.invoke(cli, ["showcase", "--dry-run"])
    assert result.exit_code == 0
    data = json.loads(result.output)
    assert data["status"] == "ok"
    assert "entrypoint" in data
