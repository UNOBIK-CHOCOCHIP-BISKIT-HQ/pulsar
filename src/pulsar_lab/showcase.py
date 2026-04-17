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
    ) -> None:
        self.repo_root = repo_root
        self.session_root = session_root
        self.tenant = tenant
        self.namespace = namespace
        self.topic = topic
        self.service_url = service_url
        self.admin_url = admin_url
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
            ("json_roundtrip", "Core produce/consume path works end-to-end.", self._json_roundtrip),
            ("typed_schema_path", "Typed schema producer/consumer path is validated.", self._typed_schema_path),
            ("capstone_produce", "Adaptive routing + SLO guardrails run on live traffic.", self._capstone_produce),
            ("flight_replay", "Incident timeline is replayable and explainable.", self._flight_replay),
            ("schema_risk_scan", "Schema change blast radius is scored before rollout.", self._schema_risk),
            ("slo_guardrail_eval", "SLO controller decisions are reproducible from snapshots.", self._slo_eval),
            ("final_summary", "Demo session outputs are indexed for sharing.", self._write_report),
        ]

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


def _index_html() -> str:
    return """<!doctype html>
<html lang="en"><head><meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>Pulsar Lab Showcase</title>
<style>
body{font-family:system-ui,Arial,sans-serif;margin:24px;background:#0b1020;color:#e8ecff}
h1,h2,h3{margin:0 0 10px}
button{margin-right:8px;padding:10px 14px;border-radius:8px;border:0;cursor:pointer;font-weight:700}
.start{background:#2ec27e}.reset{background:#f6d32d}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:14px}
.card{background:#121a35;border:1px solid #263158;border-radius:10px;padding:12px;margin:10px 0}
.ok{color:#57e389}.fail{color:#ff6b6b}.pending{color:#8f9bbf}.run{color:#8cc2ff}
.stage-list{padding-left:18px;margin:6px 0}
code,pre{background:#0a122a;border-radius:8px;padding:10px;display:block;overflow:auto}
.mono{font-family:ui-monospace,monospace}
a{color:#90c2ff}
</style></head>
<body>
<h1>Pulsar Capstone Showcase</h1>
<p>Guided, presenter-friendly live demo with mandatory capstone and expanded feature paths.</p>
<button class="start" onclick="startRun()">Start full showcase</button>
<button class="reset" onclick="resetRun()">Reset session</button>
<div class="grid">
  <div>
    <div id="meta" class="card"></div>
    <div id="map" class="card"></div>
    <div id="recovery" class="card"></div>
  </div>
  <div>
    <div id="artifacts" class="card"></div>
  </div>
</div>
<div id="stages"></div>
<script>
async function api(path, opts){const r=await fetch(path,opts); if(!r.ok){throw new Error(await r.text())}; return r.headers.get('content-type')?.includes('application/json')?r.json():r.text();}
async function startRun(){await api('/api/start',{method:'POST'}); refresh();}
async function resetRun(){await api('/api/reset',{method:'POST'}); refresh();}
function klass(s){if(s==='success') return 'ok'; if(s==='failed') return 'fail'; if(s==='running') return 'run'; return 'pending';}
const NAME_MAP = {
  preflight: "Preflight health checks",
  bootstrap: "Bootstrap topic path",
  json_roundtrip: "JSON produce/consume path",
  typed_schema_path: "Typed schema path",
  capstone_produce: "Capstone adaptive + guardrail run",
  flight_replay: "Flight replay path",
  schema_risk_scan: "Schema risk scan path",
  slo_guardrail_eval: "SLO guardrail evaluation path",
  final_summary: "Final recap report"
};
async function showArtifact(name){const txt=await api('/api/artifact?name='+encodeURIComponent(name)); document.getElementById('artifacts').innerHTML='<h3>Artifact: '+name+'</h3><pre>'+String(txt).replaceAll('<','&lt;')+'</pre>';}
async function refresh(){
  const st=await api('/api/status');
  const total=(st.stages||[]).length;
  const done=(st.stages||[]).filter(s=>s.status==='success').length;
  const running=(st.stages||[]).findIndex(s=>s.status==='running');
  const nextIdx=running>=0?running+1:(done<total?done+1:total);
  document.getElementById('meta').innerHTML=
    '<h3>Session status</h3>'+
    '<b>Status:</b> <span class="'+klass(st.status)+'">'+st.status+'</span><br/>'+
    '<b>Progress:</b> '+done+'/'+total+' complete (next: step '+nextIdx+')<br/>'+
    '<b>Session:</b> <span class="mono">'+(st.session_dir||'n/a')+'</span><br/>'+
    '<b>Error:</b> '+(st.error||'none');
  const mapRows=(st.stages||[]).map((s,i)=>'<li><span class="'+klass(s.status)+'">['+s.status+']</span> <b>'+(i+1)+'. '+(NAME_MAP[s.name]||s.name)+'</b></li>').join('');
  document.getElementById('map').innerHTML='<h3>Demo map</h3><ol class="stage-list">'+mapRows+'</ol>';
  const recover=(st.recovery_actions||[]).length?(st.recovery_actions||[]).map(x=>'<li>'+x+'</li>').join(''):'<li>None needed.</li>';
  document.getElementById('recovery').innerHTML='<h3>Recovery actions</h3><ul class="stage-list">'+recover+'</ul>';
  const cards=(st.stages||[]).map((s,i)=>'<div class="card"><h3>Step '+(i+1)+': '+(NAME_MAP[s.name]||s.name)+'</h3><div><b>Status:</b> <span class="'+klass(s.status)+'">'+s.status+'</span></div><div><b>What this proves:</b> '+s.what_this_proves+'</div><div><b>Details:</b> <code>'+JSON.stringify(s.details||{},null,2)+'</code></div><div><b>Error:</b> '+(s.error||'none')+'</div></div>');
  document.getElementById('stages').innerHTML=cards.join('');
  const artifactLinks=Object.keys(st.artifacts||{}).map(n=>'<li><a href="#" onclick="showArtifact(\\''+n+'\\');return false;">'+n+'</a> <small>'+(st.artifacts[n]||'')+'</small></li>').join('');
  document.getElementById('artifacts').innerHTML='<h3>Artifacts & recap</h3><p>Use artifacts to narrate each path and capstone proof point.</p><ul>'+artifactLinks+'</ul>';
}
setInterval(refresh, 2000); refresh();
</script></body></html>"""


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
) -> None:
    app = ShowcaseApp(
        repo_root=repo_root,
        session_root=session_root,
        tenant=tenant,
        namespace=namespace,
        topic=topic,
        service_url=service_url,
        admin_url=admin_url,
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

        def do_GET(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            if parsed.path == "/":
                self._write_text(_index_html(), "text/html; charset=utf-8")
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
