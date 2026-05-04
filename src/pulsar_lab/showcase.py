from __future__ import annotations

import json
import os
import shutil
import subprocess
import threading
import time
import webbrowser
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

import requests

# Generous upper bound for demo-stage subprocesses to tolerate cold Docker/env startup while preventing hangs.
_DEFAULT_STAGE_CMD_TIMEOUT_S = 180


@dataclass
class StageResult:
    name: str
    what_this_proves: str
    status: str = "pending"
    started_at: str | None = None
    finished_at: str | None = None
    details: dict[str, Any] = field(default_factory=dict)
    error: str | None = None


@dataclass
class ShowcaseState:
    status: str = "idle"
    started_at: str | None = None
    finished_at: str | None = None
    session_dir: str | None = None
    error: str | None = None
    stages: list[StageResult] = field(default_factory=list)
    artifacts: dict[str, str] = field(default_factory=dict)
    log_file: str | None = None
    recovery_actions: list[str] = field(default_factory=list)


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _safe_read_text(path: Path) -> str:
    try:
        return path.read_text(encoding="utf-8")
    except Exception as exc:
        return f"Unable to read artifact: {exc}"


class ShowcaseRunner:
    def __init__(
        self,
        *,
        repo_root: Path,
        session_root: Path,
        tenant: str,
        namespace: str,
        topic: str,
        service_url: str,
        admin_url: str,
        cluster_demos: bool = False,
    ) -> None:
        self.repo_root = repo_root
        self.session_root = session_root
        self.tenant = tenant
        self.namespace = namespace
        self.topic = topic
        self.service_url = service_url
        self.admin_url = admin_url
        self.cluster_demos = cluster_demos
        self.session_dir: Path | None = None
        self.log_file: Path | None = None
        self.artifacts: dict[str, Path] = {}
        self.topic_session: str = topic
        self.typed_topic_session: str = f"{topic}_typed"
        self.session_token: str = "showcase"

    def _session_topic_fqn(self) -> str:
        return f"persistent://{self.tenant}/{self.namespace}/{self.topic_session}"

    def _typed_topic_fqn(self) -> str:
        return f"persistent://{self.tenant}/{self.namespace}/{self.typed_topic_session}"

    def _trace(self, event_type: str, payload: dict[str, Any]) -> None:
        if self.log_file is None:
            return
        row = {"timestamp": _now_iso(), "event_type": event_type, "payload": payload}
        self.log_file.parent.mkdir(parents=True, exist_ok=True)
        with self.log_file.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(row, sort_keys=True) + "\n")

    def _run_cmd(self, args: list[str]) -> dict[str, Any]:
        env = dict(os.environ)
        env["PYTHONPATH"] = str(self.repo_root / "src")
        proc = subprocess.run(
            args,
            cwd=str(self.repo_root),
            capture_output=True,
            text=True,
            env=env,
            check=False,
            # Stage commands usually finish quickly; this is a hard upper bound to prevent stalled subprocesses.
            timeout=_DEFAULT_STAGE_CMD_TIMEOUT_S,
        )
        if proc.returncode != 0:
            raise RuntimeError(proc.stderr.strip() or proc.stdout.strip() or f"command failed: {' '.join(args)}")
        out = (proc.stdout or "").strip()
        if not out:
            return {}
        try:
            return json.loads(out)
        except json.JSONDecodeError:
            return {"raw_output": out}

    def _wait_for_admin(self, timeout_s: int = 60) -> bool:
        deadline = time.time() + timeout_s
        while time.time() < deadline:
            try:
                r = requests.get(f"{self.admin_url}/admin/v2/clusters", timeout=2)
                if r.ok:
                    return True
            except requests.RequestException:
                pass
            time.sleep(2)
        return False

    def _preflight(self) -> dict[str, Any]:
        import importlib.util
        import sys

        required = [
            self.repo_root / "configs/slo_snapshots.json",
            self.repo_root / "configs/downstream_registry.json",
            self.repo_root / "schemas/order_event_v1.json",
            self.repo_root / "schemas/order_event_v2.json",
        ]
        missing = [str(p) for p in required if not p.exists()]
        if missing:
            raise RuntimeError(f"missing required files: {missing}")

        docker_result = subprocess.run(
            ["docker", "info"],
            cwd=str(self.repo_root),
            capture_output=True,
            text=True,
            check=False,
        )
        if docker_result.returncode != 0:
            raise RuntimeError("docker daemon is not reachable")

        if not self._wait_for_admin(timeout_s=5):
            up = subprocess.run(
                ["docker", "compose", "up", "-d"],
                cwd=str(self.repo_root),
                capture_output=True,
                text=True,
                check=False,
            )
            if up.returncode != 0:
                raise RuntimeError(up.stderr.strip() or "failed to start docker compose")
            if not self._wait_for_admin(timeout_s=60):
                raise RuntimeError("pulsar admin endpoint did not become ready")

        missing_modules = [m for m in ["pulsar", "requests", "click", "rich"] if importlib.util.find_spec(m) is None]
        if missing_modules:
            raise RuntimeError(f"missing python modules: {missing_modules}")

        return {
            "admin_url": self.admin_url,
            "service_url": self.service_url,
            "required_files": [str(p) for p in required],
            "python": f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}",
            "module_checks": "ok",
        }

    def _bootstrap(self) -> dict[str, Any]:
        return self._run_cmd(
            [
                "python",
                "-m",
                "pulsar_lab.cli",
                "--output",
                "json",
                "bootstrap",
                "--tenant",
                self.tenant,
                "--namespace",
                self.namespace,
                "--topic",
                self.topic_session,
                "--partitions",
                "4",
            ]
        )

    def _message_persistence(self) -> dict[str, Any]:
        """Deliverable 2: durable log — messages readable after broker process restart (proposal §4.2)."""
        assert self.session_dir is not None
        result = self._run_cmd(
            [
                "python",
                "-m",
                "pulsar_lab.cli",
                "--output",
                "json",
                "persistence-demo",
                "--service-url",
                self.service_url,
                "--admin-url",
                self.admin_url,
                "--tenant",
                self.tenant,
                "--namespace",
                self.namespace,
                "--count",
                "12",
                "--timeout-ms",
                "12000",
                "--topic-prefix",
                f"showcase-persist-{self.session_token}",
            ]
        )
        out_json = self.session_dir / "message_persistence_result.json"
        out_json.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        self.artifacts["message_persistence_result"] = out_json
        if not result.get("ok", False):
            errs = result.get("errors", [])
            raise RuntimeError(f"message persistence demo failed: {errs}")
        return {
            "topic": result.get("topic", ""),
            "produced": result.get("produced", 0),
            "consumed": result.get("consumed", 0),
            "ok": True,
        }

    def _fault_tolerance(self) -> dict[str, Any]:
        """Deliverable 5 (standalone slice): broker restart — consumer resumes without duplicate or loss."""
        assert self.session_dir is not None
        result = self._run_cmd(
            [
                "python",
                "-m",
                "pulsar_lab.cli",
                "--output",
                "json",
                "fault-tolerance-demo",
                "--service-url",
                self.service_url,
                "--admin-url",
                self.admin_url,
                "--tenant",
                self.tenant,
                "--namespace",
                self.namespace,
                "--first-batch",
                "14",
                "--first-consume",
                "5",
                "--second-batch",
                "7",
                "--timeout-ms",
                "12000",
                "--topic-prefix",
                f"showcase-fault-{self.session_token}",
            ]
        )
        out_json = self.session_dir / "fault_tolerance_result.json"
        out_json.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        self.artifacts["fault_tolerance_result"] = out_json
        if not result.get("ok", False):
            errs = result.get("errors", [])
            raise RuntimeError(f"fault tolerance demo failed: {errs}")
        return {
            "topic": result.get("topic", ""),
            "unique_total": result.get("unique_total", 0),
            "overlap_count": len(result.get("overlap_message_ids", []) or []),
            "ok": True,
        }

    def _broker_takeover(self) -> dict[str, Any]:
        """Deliverable 5 (full): broker failure — surviving broker takes over topic ownership."""
        assert self.session_dir is not None
        result = self._run_cmd(
            [
                "python",
                "-m",
                "pulsar_lab.cli",
                "--output",
                "json",
                "broker-takeover-demo",
                "--service-url",
                self.service_url,
                "--admin-url",
                self.admin_url,
                "--tenant",
                self.tenant,
                "--namespace",
                self.namespace,
                "--first-batch",
                "14",
                "--first-consume",
                "5",
                "--second-batch",
                "7",
                "--timeout-ms",
                "12000",
                "--broker-container",
                "broker-2",
                "--topic-prefix",
                f"showcase-takeover-{self.session_token}",
            ]
        )
        out_json = self.session_dir / "broker_takeover_result.json"
        out_json.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        self.artifacts["broker_takeover_result"] = out_json
        if not result.get("ok", False):
            errs = result.get("errors", [])
            raise RuntimeError(f"broker takeover demo failed: {errs}")
        return {
            "topic": result.get("topic", ""),
            "owner_before": result.get("owner_before"),
            "owner_during_outage": result.get("owner_during_outage"),
            "unique_total": result.get("unique_total", 0),
            "ok": True,
        }

    def _json_roundtrip(self) -> dict[str, Any]:
        assert self.session_dir is not None
        topic = self._session_topic_fqn()
        produce = self._run_cmd(
            [
                "python",
                "-m",
                "pulsar_lab.cli",
                "--output",
                "json",
                "produce",
                "--topic",
                topic,
                "--count",
                "8",
                "--interval-ms",
                "0",
            ]
        )
        consume = self._run_cmd(
            [
                "python",
                "-m",
                "pulsar_lab.cli",
                "--output",
                "json",
                "consume",
                "--topic",
                topic,
                "--subscription",
                f"showcase-json-sub-{self.session_token}",
                "--consumer-type",
                "shared",
                "--initial-position",
                "earliest",
                "--max-messages",
                "8",
            ]
        )
        out_json = self.session_dir / "json_roundtrip.json"
        out_json.write_text(json.dumps({"produce": produce, "consume": consume}, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        self.artifacts["json_roundtrip"] = out_json
        return {"produced": produce.get("produced", 0), "consumed": consume.get("consumed", 0), "topic": topic}

    def _typed_schema_path(self) -> dict[str, Any]:
        assert self.session_dir is not None
        self._run_cmd(
            [
                "python",
                "-m",
                "pulsar_lab.cli",
                "--output",
                "json",
                "bootstrap",
                "--tenant",
                self.tenant,
                "--namespace",
                self.namespace,
                "--topic",
                self.typed_topic_session,
                "--partitions",
                "2",
            ]
        )
        topic = self._typed_topic_fqn()
        produce = self._run_cmd(
            [
                "python",
                "-m",
                "pulsar_lab.cli",
                "--output",
                "json",
                "produce-orders",
                "--topic",
                topic,
                "--count",
                "5",
                "--interval-ms",
                "0",
            ]
        )
        consume = self._run_cmd(
            [
                "python",
                "-m",
                "pulsar_lab.cli",
                "--output",
                "json",
                "consume-orders",
                "--topic",
                topic,
                "--subscription",
                f"showcase-typed-sub-{self.session_token}",
                "--max-messages",
                "5",
            ]
        )
        out_json = self.session_dir / "typed_schema_path.json"
        out_json.write_text(json.dumps({"produce_orders": produce, "consume_orders": consume}, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        self.artifacts["typed_schema_path"] = out_json
        return {"produced": produce.get("produced", 0), "consumed": consume.get("consumed", 0), "topic": topic}

    def _capstone_produce(self) -> dict[str, Any]:
        assert self.session_dir is not None
        record_file = self.session_dir / "flight_session.jsonl"
        result = self._run_cmd(
            [
                "python",
                "-m",
                "pulsar_lab.cli",
                "--output",
                "json",
                "capstone-produce",
                "--topic",
                self._session_topic_fqn(),
                "--count",
                "30",
                "--key-space",
                "2",
                "--adaptive-min-messages",
                "8",
                "--adaptive-hot-threshold",
                "0.15",
                "--interval-ms",
                "5",
                "--snapshot-file",
                "configs/slo_snapshots.json",
                "--record-file",
                str(record_file),
            ]
        )
        self.artifacts["flight_recording"] = record_file
        return result

    def _flight_replay(self) -> dict[str, Any]:
        assert self.session_dir is not None
        record_file = self.artifacts["flight_recording"]
        replay_json = self.session_dir / "flight_replay.json"
        result = self._run_cmd(
            [
                "python",
                "-m",
                "pulsar_lab.cli",
                "--output",
                "json",
                "flight-replay",
                "--record-file",
                str(record_file),
                "--speed",
                "10",
                "--max-events",
                "40",
            ]
        )
        replay_json.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        self.artifacts["flight_replay"] = replay_json
        return {"replayed_events": result.get("replayed_events", 0)}

    def _schema_risk(self) -> dict[str, Any]:
        assert self.session_dir is not None
        out_json = self.session_dir / "schema_risk_report.json"
        out_md = self.session_dir / "schema_risk_report.md"
        result = self._run_cmd(
            [
                "python",
                "-m",
                "pulsar_lab.cli",
                "--output",
                "json",
                "schema-risk-scan",
                "--old-schema",
                "schemas/order_event_v1.json",
                "--new-schema",
                "schemas/order_event_v2.json",
                "--registry",
                "configs/downstream_registry.json",
                "--output-json",
                str(out_json),
                "--output-markdown",
                str(out_md),
            ]
        )
        self.artifacts["schema_risk_json"] = out_json
        self.artifacts["schema_risk_markdown"] = out_md
        return {"summary_risk_score": result.get("summary_risk_score"), "risk_level": result.get("risk_level")}

    def _slo_eval(self) -> dict[str, Any]:
        assert self.session_dir is not None
        out_json = self.session_dir / "slo_guardrail_eval.json"
        result = self._run_cmd(
            [
                "python",
                "-m",
                "pulsar_lab.cli",
                "--output",
                "json",
                "slo-guardrail-eval",
                "--snapshot-file",
                "configs/slo_snapshots.json",
                "--max-p99-latency-ms",
                "200",
                "--max-backlog",
                "1000",
                "--max-error-rate",
                "0.05",
            ]
        )
        out_json.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        self.artifacts["slo_guardrail_eval"] = out_json
        return {"decisions": len(result.get("decisions", []))}

    def _verify_ordering(self) -> dict[str, Any]:
        """Deliverable 4: ordering guarantees — sequence numbers assigned at broker,
        verified at consumer per partition (proposal §4.4)."""
        assert self.session_dir is not None
        topic = self._session_topic_fqn()
        # Produce a small batch, then verify per-partition ordering via message_id basis.
        self._run_cmd(
            [
                "python",
                "-m",
                "pulsar_lab.cli",
                "--output",
                "json",
                "produce",
                "--topic",
                topic,
                "--count",
                "12",
                "--interval-ms",
                "0",
            ]
        )
        result = self._run_cmd(
            [
                "python",
                "-m",
                "pulsar_lab.cli",
                "--output",
                "json",
                "verify-ordering",
                "--topic",
                topic,
                "--subscription",
                f"showcase-ordering-{self.session_token}",
                "--consumer-type",
                "exclusive",
                "--initial-position",
                "earliest",
                "--max-messages",
                "12",
                "--ordering-basis",
                "message_id",
            ]
        )
        out_json = self.session_dir / "ordering_verification.json"
        out_json.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        self.artifacts["ordering_verification"] = out_json
        violations = result.get("violations", [])
        if violations:
            raise RuntimeError(f"ordering violations detected: {violations[:3]}")
        return {
            "consumed": result.get("consumed", 0),
            "partitions_seen": result.get("partitions_seen", []),
            "violations": 0,
            "ok": result.get("ok", False),
        }

    def _fan_out(self) -> dict[str, Any]:
        """Deliverable 3: fan-out — multiple concurrent consumers each receive every
        published message via distinct subscriptions (proposal §4.3)."""
        assert self.session_dir is not None
        topic = self._session_topic_fqn()
        result = self._run_cmd(
            [
                "python",
                "-m",
                "pulsar_lab.cli",
                "--output",
                "json",
                "fan-out-demo",
                "--topic",
                topic,
                "--consumers",
                "3",
                "--messages",
                "6",
                "--timeout-ms",
                "8000",
                "--subscription-prefix",
                f"showcase-fanout-{self.session_token}",
            ]
        )
        out_json = self.session_dir / "fan_out_result.json"
        out_json.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        self.artifacts["fan_out_result"] = out_json
        if not result.get("ok", False):
            errors = result.get("errors", [])
            raise RuntimeError(f"fan-out demo failed: {errors}")
        return {
            "produced": result.get("produced", 0),
            "consumers": len(result.get("results", [])),
            "ok": True,
        }

    def _load_balance(self) -> dict[str, Any]:
        """Deliverable 6 (standalone slice): competing consumers share work on a subscription."""
        assert self.session_dir is not None
        topic = self._session_topic_fqn()
        result = self._run_cmd(
            [
                "python",
                "-m",
                "pulsar_lab.cli",
                "--output",
                "json",
                "load-balance-demo",
                "--topic",
                topic,
                "--consumers",
                "3",
                "--messages",
                "18",
                "--timeout-ms",
                "3000",
                "--overall-timeout-ms",
                "20000",
                "--subscription-prefix",
                f"showcase-lb-{self.session_token}",
            ]
        )
        out_json = self.session_dir / "load_balance_result.json"
        out_json.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        self.artifacts["load_balance_result"] = out_json
        if not result.get("ok", False):
            errors = result.get("errors", [])
            raise RuntimeError(f"load-balance demo failed: {errors}")
        return {
            "produced": result.get("produced", 0),
            "unique_consumed_total": result.get("unique_consumed_total", 0),
            "consumer_breakdown": [
                {"consumer": r["consumer"].split("-")[-1], "consumed": r["consumed"]}
                for r in result.get("results", [])
            ],
            "ok": True,
        }

    def _cluster_rebalance(self) -> dict[str, Any]:
        """Deliverable 6 (full): coordinator-driven partition/bundle rebalance across brokers."""
        assert self.session_dir is not None
        result = self._run_cmd(
            [
                "python",
                "-m",
                "pulsar_lab.cli",
                "--output",
                "json",
                "cluster-rebalance-demo",
                "--admin-url",
                self.admin_url,
                "--tenant",
                self.tenant,
                "--namespace",
                self.namespace,
                "--partitions",
                "8",
                "--desired-bundles",
                "4",
                "--stop-broker-container",
                "broker-2",
                "--timeout-seconds",
                "60",
                "--topic-prefix",
                f"showcase-rebalance-{self.session_token}",
            ]
        )
        out_json = self.session_dir / "cluster_rebalance_result.json"
        out_json.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        self.artifacts["cluster_rebalance_result"] = out_json
        if not result.get("ok", False):
            errors = result.get("errors", [])
            raise RuntimeError(f"cluster rebalance demo failed: {errors}")
        return {
            "topic": result.get("topic", ""),
            "active_brokers_before": result.get("active_brokers_before", []),
            "active_brokers_during": result.get("active_brokers_during", []),
            "active_brokers_after": result.get("active_brokers_after", []),
            "ok": True,
        }

    def _durable_subscription(self) -> dict[str, Any]:
        """Deliverable 7: durable subscriptions — consumer offset is persisted so subscribers
        resume from last ACK'd position after disconnect (proposal §4.7)."""
        assert self.session_dir is not None
        # Use a fresh topic to ensure message counts are predictable and not skewed by earlier stages.
        topic_name = f"{self.topic_session}-durable"
        self._run_cmd(
            [
                "python",
                "-m",
                "pulsar_lab.cli",
                "--output",
                "json",
                "bootstrap",
                "--tenant",
                self.tenant,
                "--namespace",
                self.namespace,
                "--topic",
                topic_name,
                "--partitions",
                "1",
            ]
        )
        topic_fqn = f"persistent://{self.tenant}/{self.namespace}/{topic_name}"
        result = self._run_cmd(
            [
                "python",
                "-m",
                "pulsar_lab.cli",
                "--output",
                "json",
                "durable-subscription-demo",
                "--topic",
                topic_fqn,
                "--subscription",
                f"showcase-durable-{self.session_token}",
                "--first-batch",
                "12",
                "--first-consume",
                "4",
                "--second-batch",
                "6",
                "--timeout-ms",
                "8000",
            ]
        )
        out_json = self.session_dir / "durable_subscription_result.json"
        out_json.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        self.artifacts["durable_subscription_result"] = out_json
        if not result.get("ok", False):
            raise RuntimeError("durable subscription demo failed — cursor did not resume correctly")
        return {
            "produced_first": result.get("produced_first", 0),
            "consumed_first": result.get("consumed_first", 0),
            "produced_second": result.get("produced_second", 0),
            "consumed_after_restart": result.get("consumed_after_restart", 0),
            "expected_remaining": result.get("expected_remaining", 0),
            "ok": True,
        }

    def _retention_policy(self) -> dict[str, Any]:
        """Deliverable 8 (standalone slice): time- and size-based retention configured and read back."""
        assert self.session_dir is not None
        result = self._run_cmd(
            [
                "python",
                "-m",
                "pulsar_lab.cli",
                "--output",
                "json",
                "retention-policy-demo",
                "--tenant",
                self.tenant,
                "--namespace",
                self.namespace,
                "--time-minutes",
                "60",
                "--size-mb",
                "512",
            ]
        )
        out_json = self.session_dir / "retention_policy_result.json"
        out_json.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        self.artifacts["retention_policy_result"] = out_json
        if not result.get("ok", False):
            errors = result.get("errors", [])
            raise RuntimeError(f"retention policy demo failed: {errors}")
        retention = result.get("retention") or {}
        return {
            "retention_time_minutes": retention.get("retentionTimeInMinutes"),
            "retention_size_mb": retention.get("retentionSizeInMB"),
            "ok": True,
        }

    def _retention_compaction(self) -> dict[str, Any]:
        """Deliverable 8 (full-ish): trigger storage compaction and inspect internal ledgers."""
        assert self.session_dir is not None
        result = self._run_cmd(
            [
                "python",
                "-m",
                "pulsar_lab.cli",
                "--output",
                "json",
                "retention-compaction-demo",
                "--service-url",
                self.service_url,
                "--admin-url",
                self.admin_url,
                "--tenant",
                self.tenant,
                "--namespace",
                self.namespace,
                "--retention-time-minutes",
                "10",
                "--retention-size-mb",
                "128",
                "--messages",
                "60",
                "--timeout-seconds",
                "45",
                "--topic-prefix",
                f"showcase-retention-{self.session_token}",
            ]
        )
        out_json = self.session_dir / "retention_compaction_result.json"
        out_json.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        self.artifacts["retention_compaction_result"] = out_json
        if not result.get("ok", False):
            errors = result.get("errors", [])
            raise RuntimeError(f"retention compaction demo failed: {errors}")
        return {
            "topic": result.get("topic", ""),
            "retention": result.get("retention", {}) or {},
            "compaction_status": result.get("compaction_status"),
            "ok": True,
        }

    def _write_report(self) -> dict[str, Any]:
        assert self.session_dir is not None
        report_path = self.session_dir / "DEMO_REPORT.md"
        lines = [
            "# Showcase Demo Report",
            "",
            f"- Generated: {_now_iso()}",
            f"- Topic: `{self._session_topic_fqn()}`",
            f"- Typed Topic: `{self._typed_topic_fqn()}`",
            "",
            "## Artifacts",
        ]
        for name, path in sorted(self.artifacts.items()):
            lines.append(f"- `{name}`: `{path}`")
        report_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        self.artifacts["demo_report"] = report_path
        return {"report_file": str(report_path)}

    @staticmethod
    def _recovery_actions(stage_name: str) -> list[str]:
        action_map = {
            "preflight": [
                "Start Docker daemon and retry.",
                "Run `make up` to start local Pulsar if it is not running.",
                "Verify required files under `configs/` and `schemas/` exist.",
            ],
            "bootstrap": [
                "Check Pulsar admin API at http://localhost:8080/admin/v2/clusters.",
                "Run `pulsar-lab status --output pretty` to inspect cluster health.",
            ],
            "json_roundtrip": [
                "Verify topic permissions and broker connectivity.",
                "Retry the run after `make showcase` reset.",
            ],
            "message_persistence": [
                "Confirm the Pulsar container name matches `persistence-demo` default (`pulsar-standalone`).",
                "Ensure Docker can restart the broker container without permission errors.",
                "Run `pulsar-lab persistence-demo` manually with --output pretty for details.",
            ],
            "fault_tolerance": [
                "Same as persistence: Docker must be able to restart `pulsar-standalone`.",
                "If the broker is slow to restart, increase `--health-timeout-seconds` on the CLI demo.",
                "Run `pulsar-lab fault-tolerance-demo` manually with --output pretty for details.",
            ],
            "broker_takeover": [
                "Start multi-broker Pulsar with `make up-cluster` (docker-compose.cluster.yml).",
                "Ensure Docker can stop/start `broker-1`/`broker-2` without permission errors.",
                "Run `pulsar-lab broker-takeover-demo` manually with --output pretty for details.",
            ],
            "typed_schema_path": [
                "Verify typed topic bootstrap completed.",
                "Check schema-related command output in session artifacts.",
            ],
            "capstone_produce": [
                "Confirm snapshots config exists at `configs/slo_snapshots.json`.",
                "Inspect capstone metrics in session artifacts.",
            ],
            "flight_replay": [
                "Confirm a flight recording was generated in this session.",
                "Retry from a fresh reset session.",
            ],
            "schema_risk_scan": [
                "Verify schema files and downstream registry JSON are valid.",
                "Run schema scan command manually for detailed errors.",
            ],
            "slo_guardrail_eval": [
                "Verify snapshots file format and values.",
                "Run guardrail eval manually to inspect raw output.",
            ],
            "verify_ordering": [
                "Ensure the bootstrap topic has enough partitions (--partitions 4).",
                "Check that earlier produce stages succeeded and messages are present.",
                "Run `pulsar-lab verify-ordering` manually with --output pretty for details.",
            ],
            "fan_out": [
                "Ensure all consumers can subscribe; check broker connection limits.",
                "Reduce --consumers count or --messages if broker is under memory pressure.",
                "Run `pulsar-lab fan-out-demo` manually with --output pretty for details.",
            ],
            "load_balance": [
                "Increase --overall-timeout-ms if all messages were not consumed in time.",
                "Verify broker partitions are reachable from each consumer thread.",
                "Run `pulsar-lab load-balance-demo` manually with --output pretty for details.",
            ],
            "cluster_rebalance": [
                "Start multi-broker Pulsar with `make up-cluster` (docker-compose.cluster.yml).",
                "Ensure the stopped broker container name matches `--stop-broker-container` (default: broker-2).",
                "Run `pulsar-lab cluster-rebalance-demo` manually with --output pretty for details.",
            ],
            "durable_subscription": [
                "Verify topic has messages; check that the first-consume batch completed.",
                "Ensure no other consumer holds the exclusive subscription cursor.",
                "Run `pulsar-lab durable-subscription-demo` manually for details.",
            ],
            "retention_policy": [
                "Confirm the Pulsar admin API supports the retention endpoint for your version.",
                "Check that tenant/namespace were created successfully in the bootstrap stage.",
                "Run `pulsar-lab retention-policy-demo` manually with --output pretty for details.",
            ],
            "retention_compaction": [
                "Confirm topic compaction is enabled and broker has enough resources.",
                "Increase --timeout-seconds if compaction takes longer on cold start.",
                "Run `pulsar-lab retention-compaction-demo` manually with --output pretty for details.",
            ],
        }
        return action_map.get(stage_name, ["Reset session and rerun showcase."])

    def run(self, state: ShowcaseState, lock: threading.Lock) -> None:
        session_name = datetime.now(timezone.utc).strftime("session-%Y%m%d-%H%M%S")
        self.session_token = datetime.now(timezone.utc).strftime("%m%d%H%M%S")
        self.topic_session = f"{self.topic}-{self.session_token}"
        self.typed_topic_session = f"{self.topic_session}-typed"
        self.session_dir = self.session_root / session_name
        self.session_dir.mkdir(parents=True, exist_ok=True)
        self.log_file = self.session_dir / "showcase_trace.jsonl"
        self.artifacts = {}

        stage_defs = [
            ("preflight", "Environment is demo-ready and recoverable.", self._preflight),
            ("bootstrap", "Tenant/namespace/topic are provisioned.", self._bootstrap),
            ("json_roundtrip", "Topic-based messaging: named topic, live subscribers (proposal D1).", self._json_roundtrip),
            ("message_persistence", "Messages survive broker restart; no loss after recovery (proposal D2).", self._message_persistence),
            ("fan_out", "Fan-out: 3 independent subscribers each receive all messages (proposal D3).", self._fan_out),
            ("verify_ordering", "Broker-assigned order per partition verified at consumer (proposal D4).", self._verify_ordering),
            ("fault_tolerance", "Broker restart: consumer resumes without dup/loss (proposal D5 slice).", self._fault_tolerance),
            ("load_balance", "Shared-subscription competing consumers (proposal D6 slice).", self._load_balance),
            ("durable_subscription", "Consumer cursor persists; resume after disconnect (proposal D7).", self._durable_subscription),
            ("retention_policy", "Time + size retention configured and read back (proposal D8 slice).", self._retention_policy),
            ("typed_schema_path", "Typed schema producer/consumer path is validated.", self._typed_schema_path),
            ("capstone_produce", "Adaptive routing + SLO guardrails run on live traffic.", self._capstone_produce),
            ("flight_replay", "Incident timeline is replayable and explainable.", self._flight_replay),
            ("schema_risk_scan", "Schema change blast radius is scored before rollout.", self._schema_risk),
            ("slo_guardrail_eval", "SLO controller decisions are reproducible from snapshots.", self._slo_eval),
            ("final_summary", "Demo session outputs are indexed for sharing.", self._write_report),
        ]
        if self.cluster_demos:
            def _insert_after(stage_name: str, entry: tuple[str, str, Any]) -> None:
                for idx, (name, _proves, _fn) in enumerate(stage_defs):
                    if name == stage_name:
                        stage_defs.insert(idx + 1, entry)
                        return

            _insert_after(
                "fault_tolerance",
                (
                    "broker_takeover",
                    "Broker failure: surviving broker takes ownership and clients resume (proposal D5).",
                    self._broker_takeover,
                ),
            )
            _insert_after(
                "load_balance",
                (
                    "cluster_rebalance",
                    "Coordinator-driven bundle rebalance across brokers on leave/join (proposal D6).",
                    self._cluster_rebalance,
                ),
            )
            _insert_after(
                "retention_policy",
                (
                    "retention_compaction",
                    "Storage compaction triggered and internal ledger state inspected (proposal D8).",
                    self._retention_compaction,
                ),
            )

        with lock:
            state.status = "running"
            state.started_at = _now_iso()
            state.finished_at = None
            state.error = None
            state.session_dir = str(self.session_dir)
            state.log_file = str(self.log_file)
            state.artifacts = {}
            state.recovery_actions = []
            state.stages = [StageResult(name=s[0], what_this_proves=s[1]) for s in stage_defs]

        self._trace("session.started", {"session_dir": str(self.session_dir)})
        for index, (_name, _proves, action) in enumerate(stage_defs):
            with lock:
                stage = state.stages[index]
                stage.status = "running"
                stage.started_at = _now_iso()
                stage.error = None
            self._trace("stage.started", {"stage": stage.name})
            try:
                details = action()
                with lock:
                    stage.status = "success"
                    stage.finished_at = _now_iso()
                    stage.details = details
                self._trace("stage.success", {"stage": stage.name, "details": details})
            except Exception as exc:
                with lock:
                    stage.status = "failed"
                    stage.finished_at = _now_iso()
                    stage.error = str(exc)
                    state.status = "failed"
                    state.error = str(exc)
                    state.finished_at = _now_iso()
                    state.artifacts = {k: str(v) for k, v in self.artifacts.items()}
                    state.recovery_actions = self._recovery_actions(stage.name)
                self._trace("stage.failed", {"stage": stage.name, "error": str(exc)})
                self._trace("session.failed", {"error": str(exc)})
                return

        with lock:
            state.status = "success"
            state.finished_at = _now_iso()
            state.error = None
            state.artifacts = {k: str(v) for k, v in self.artifacts.items()}
        self._trace("session.success", {"artifacts": state.artifacts})


class ShowcaseApp:
    def __init__(
        self,
        *,
        repo_root: Path,
        session_root: Path,
        tenant: str,
        namespace: str,
        topic: str,
        service_url: str,
        admin_url: str,
        cluster_demos: bool = False,
    ) -> None:
        self.repo_root = repo_root
        self.session_root = session_root
        self.runner = ShowcaseRunner(
            repo_root=repo_root,
            session_root=session_root,
            tenant=tenant,
            namespace=namespace,
            topic=topic,
            service_url=service_url,
            admin_url=admin_url,
            cluster_demos=cluster_demos,
        )
        self.state = ShowcaseState()
        self._lock = threading.Lock()
        self._thread: threading.Thread | None = None

    def start(self) -> bool:
        with self._lock:
            if self.state.status == "running":
                return False
            self.state = ShowcaseState()
        self._thread = threading.Thread(target=self.runner.run, args=(self.state, self._lock), daemon=True)
        self._thread.start()
        return True

    def reset(self) -> None:
        with self._lock:
            if self.state.status == "running":
                raise RuntimeError("cannot reset while showcase is running")
            if self.state.session_dir:
                shutil.rmtree(self.state.session_dir, ignore_errors=True)
            self.state = ShowcaseState()

    def status_dict(self) -> dict[str, Any]:
        with self._lock:
            payload = asdict(self.state)
        return payload

    def artifact_content(self, name: str) -> tuple[str, str]:
        status = self.status_dict()
        path = status.get("artifacts", {}).get(name)
        if not path:
            raise FileNotFoundError(f"artifact not found: {name}")
        artifact_path = Path(path).resolve()
        session_root = self.session_root.resolve()
        if not artifact_path.is_file():
            raise FileNotFoundError(f"artifact not found: {name}")
        if not artifact_path.is_relative_to(session_root):
            raise PermissionError(f"artifact outside session root: {name}")
        if artifact_path.suffix.lower() in {".json", ".jsonl"}:
            mime = "application/json"
        else:
            mime = "text/plain; charset=utf-8"
        return _safe_read_text(artifact_path), mime

    def trace_tail(self, tail: int = 120) -> str:
        tail = max(1, min(int(tail), 2000))
        status = self.status_dict()
        path = status.get("log_file")
        if not path:
            return ""
        log_path = Path(path).resolve()
        session_root = self.session_root.resolve()
        if not log_path.is_file():
            return ""
        if not log_path.is_relative_to(session_root):
            raise PermissionError("trace log outside session root")

        try:
            size = log_path.stat().st_size
            start = max(0, size - 256_000)
            with log_path.open("rb") as fh:
                fh.seek(start)
                chunk = fh.read()
            text = chunk.decode("utf-8", errors="replace")
        except Exception as exc:
            return f"Unable to read trace: {exc}"

        lines = [ln for ln in text.splitlines() if ln.strip()]
        return "\n".join(lines[-tail:]) + ("\n" if lines else "")


# NOTE: _index_html() was removed — the showcase HTTP server serves the full
# web UI from web/index.html (static files under src/pulsar_lab/web/).
# See serve_showcase() / Handler._serve_static() below.


def serve_showcase(
    *,
    host: str,
    port: int,
    repo_root: Path,
    session_root: Path,
    tenant: str,
    namespace: str,
    topic: str,
    service_url: str,
    admin_url: str,
    open_browser: bool = False,
    cluster_demos: bool = False,
) -> None:
    app = ShowcaseApp(
        repo_root=repo_root,
        session_root=session_root,
        tenant=tenant,
        namespace=namespace,
        topic=topic,
        service_url=service_url,
        admin_url=admin_url,
        cluster_demos=cluster_demos,
    )

    class Handler(BaseHTTPRequestHandler):
        def _write_json(self, payload: dict[str, Any], status: int = 200) -> None:
            raw = json.dumps(payload, indent=2, sort_keys=True).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _write_text(self, body: str, content_type: str = "text/plain; charset=utf-8", status: int = 200) -> None:
            raw = body.encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _serve_static(self, filename: str, content_type: str) -> None:
            web_dir = Path(__file__).parent / "web"
            file_path = web_dir / filename
            if not file_path.exists():
                self._write_json({"status": "error", "error": "not found"}, status=404)
                return
            self._write_text(file_path.read_text(encoding="utf-8"), content_type)

        def do_GET(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            if parsed.path in ("/", "/index.html"):
                self._serve_static("index.html", "text/html; charset=utf-8")
                return
            if parsed.path == "/visualization.html":
                self._serve_static("visualization.html", "text/html; charset=utf-8")
                return
            if parsed.path == "/styles.css":
                self._serve_static("styles.css", "text/css")
                return
            if parsed.path == "/app.js":
                self._serve_static("app.js", "application/javascript")
                return
            if parsed.path == "/viz.js":
                self._serve_static("viz.js", "application/javascript")
                return
            if parsed.path == "/api/status":
                self._write_json(app.status_dict())
                return
            if parsed.path == "/api/artifact":
                name = parse_qs(parsed.query).get("name", [""])[0]
                try:
                    text, mime = app.artifact_content(name)
                    self._write_text(text, mime)
                except Exception as exc:
                    self._write_json({"status": "error", "error": str(exc)}, status=404)
                return
            if parsed.path == "/api/trace":
                tail_raw = parse_qs(parsed.query).get("tail", ["120"])[0]
                try:
                    text = app.trace_tail(int(tail_raw))
                    self._write_text(text, "text/plain; charset=utf-8")
                except Exception as exc:
                    self._write_json({"status": "error", "error": str(exc)}, status=404)
                return
            self._write_json({"status": "error", "error": "not found"}, status=404)

        def do_POST(self) -> None:  # noqa: N802
            if self.path == "/api/start":
                started = app.start()
                if started:
                    self._write_json({"status": "ok"})
                else:
                    self._write_json({"status": "already-running"}, status=HTTPStatus.CONFLICT)
                return
            if self.path == "/api/reset":
                try:
                    app.reset()
                except Exception as exc:
                    self._write_json({"status": "error", "error": str(exc)}, status=HTTPStatus.CONFLICT)
                    return
                self._write_json({"status": "ok"})
                return
            self._write_json({"status": "error", "error": "not found"}, status=404)

        def log_message(self, format_string: str, *args: Any) -> None:
            return

    server = ThreadingHTTPServer((host, port), Handler)
    if open_browser:
        webbrowser.open(f"http://{host}:{port}", new=1, autoraise=True)
    server.serve_forever()
