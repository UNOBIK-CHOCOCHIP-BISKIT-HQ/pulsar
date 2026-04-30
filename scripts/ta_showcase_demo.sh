#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

export PYTHONPATH="$ROOT_DIR/src"
export PULSAR_LAB_LOG_LEVEL="${PULSAR_LAB_LOG_LEVEL:-WARNING}"
CLI=(python -m pulsar_lab.cli)

TENANT="${TENANT:-acme}"
NAMESPACE="${NAMESPACE:-retail}"
ORDERS_TOPIC_SHORT="${ORDERS_TOPIC_SHORT:-orders}"
RETURNS_TOPIC_SHORT="${RETURNS_TOPIC_SHORT:-returns}"
TYPED_TOPIC_SHORT="${TYPED_TOPIC_SHORT:-orders_typed}"
ORDERS_TOPIC="persistent://${TENANT}/${NAMESPACE}/${ORDERS_TOPIC_SHORT}"
RETURNS_TOPIC="persistent://${TENANT}/${NAMESPACE}/${RETURNS_TOPIC_SHORT}"
TYPED_TOPIC="persistent://${TENANT}/${NAMESPACE}/${TYPED_TOPIC_SHORT}"
RECORD_FILE="artifacts/flight/ta_showcase_session.jsonl"
RESULTS_DIR="artifacts/results"

INTERACTIVE=1
if [[ "${DEMO_NON_INTERACTIVE:-0}" == "1" ]]; then
  INTERACTIVE=0
fi
if [[ ! -t 0 ]]; then
  INTERACTIVE=0
fi

mkdir -p logs artifacts/flight "$RESULTS_DIR"
LOG_FILE="logs/ta-showcase-$(date +%Y%m%d-%H%M%S).log"

run() {
  echo "$ $*" | tee -a "$LOG_FILE"
  "$@" 2>&1 | tee -a "$LOG_FILE"
  echo "" | tee -a "$LOG_FILE"
}

announce() {
  echo "" | tee -a "$LOG_FILE"
  echo "=== $1 ===" | tee -a "$LOG_FILE"
}

pause_for_step() {
  local title="$1"
  if [[ "$INTERACTIVE" -eq 0 ]]; then
    return 0
  fi
  while true; do
    printf "[ta-demo] %s\nPress Enter to run this step, or type q to quit: " "$title"
    read -r choice
    case "$choice" in
      "")
        return 0
        ;;
      q|Q|quit|QUIT)
        echo "Exiting showcase at your request." | tee -a "$LOG_FILE"
        exit 0
        ;;
      *)
        echo "Please press Enter or type q." | tee -a "$LOG_FILE"
        ;;
    esac
  done
}

run_step() {
  local title="$1"
  shift
  announce "$title"
  pause_for_step "$title"
  run "$@"
}

echo "Running TA showcase demo. Logs: $LOG_FILE" | tee -a "$LOG_FILE"
if [[ "$INTERACTIVE" -eq 1 ]]; then
  echo "Interactive mode is ON." | tee -a "$LOG_FILE"
else
  echo "Interactive mode is OFF (set DEMO_NON_INTERACTIVE=0 to force prompts)." | tee -a "$LOG_FILE"
fi

announce "Preflight checks"
pause_for_step "Preflight checks"

if ! docker info >/dev/null 2>&1; then
  echo "Docker daemon is not running. Start Docker Desktop/Engine and rerun this script." | tee -a "$LOG_FILE"
  exit 1
fi

python - <<'PY'
import importlib
mods = ["pulsar", "requests", "click", "rich"]
missing = [m for m in mods if importlib.util.find_spec(m) is None]
if missing:
    raise SystemExit(f"Missing Python packages: {missing}. Install with: python -m pip install -e .")
print("Python dependencies look good.")
PY

run_step "Start Pulsar standalone container" docker compose up -d

announce "Wait for Pulsar admin API"
pause_for_step "Wait for Pulsar admin API"
READY=0
for _ in {1..60}; do
  if curl -fsS "http://localhost:8080/admin/v2/clusters" >/dev/null 2>&1; then
    READY=1
    break
  fi
  sleep 2
done
if [[ "$READY" -ne 1 ]]; then
  echo "Pulsar admin API did not become ready in time." | tee -a "$LOG_FILE"
  exit 1
fi

echo "Pulsar is ready." | tee -a "$LOG_FILE"

run_step "Configure defaults (config set)" "${CLI[@]}" config set service_url=pulsar://localhost:6650
run_step "Configure defaults (admin URL)" "${CLI[@]}" config set admin_url=http://localhost:8080
run_step "Configure defaults (cluster)" "${CLI[@]}" config set cluster=standalone
run_step "Show merged configuration" "${CLI[@]}" config show

run_step "Doctor: environment diagnostics" "${CLI[@]}" doctor
run_step "Status: broker health/metadata" "${CLI[@]}" status --namespace "${TENANT}/${NAMESPACE}"

run_step "Bootstrap orders topic" "${CLI[@]}" bootstrap --tenant "$TENANT" --namespace "$NAMESPACE" --topic "$ORDERS_TOPIC_SHORT" --partitions 4
run_step "Bootstrap returns topic" "${CLI[@]}" bootstrap --tenant "$TENANT" --namespace "$NAMESPACE" --topic "$RETURNS_TOPIC_SHORT" --partitions 2
run_step "Bootstrap typed orders topic" "${CLI[@]}" bootstrap --tenant "$TENANT" --namespace "$NAMESPACE" --topic "$TYPED_TOPIC_SHORT" --partitions 2

run_step "Produce JSON orders (async)" "${CLI[@]}" produce --topic "$ORDERS_TOPIC" --count 12 --interval-ms 30 --key-space 4 --async
run_step "Produce JSON returns" "${CLI[@]}" produce --topic "$RETURNS_TOPIC" --count 6 --interval-ms 20 --key-space 2

run_step "Consume from multiple topics" "${CLI[@]}" consume-multi --topics "$ORDERS_TOPIC" --topics "$RETURNS_TOPIC" --subscription ta-multi-sub --max-messages 8
run_step "Consume JSON orders" "${CLI[@]}" consume --topic "$ORDERS_TOPIC" --subscription orders-sub --consumer-type shared --initial-position earliest --max-messages 12
run_step "Read via Reader API" "${CLI[@]}" read --topic "$ORDERS_TOPIC" --start-message-id earliest --max-messages 3

run_step "Produce typed OrderEvent messages" "${CLI[@]}" produce-orders --topic "$TYPED_TOPIC" --count 6 --interval-ms 20
run_step "Consume typed OrderEvent messages" "${CLI[@]}" consume-orders --topic "$TYPED_TOPIC" --subscription typed-orders-sub --max-messages 6

run_step "Consume with DLT policy" "${CLI[@]}" consume-dlt --topic "$ORDERS_TOPIC" --subscription dlt-demo-sub --max-messages 4 --max-redeliver-count 3

announce "Capstone live session: hot-key dashboard + adaptive producer"
pause_for_step "Capstone live session"
rm -f "$RECORD_FILE"
"${CLI[@]}" hot-key-watch --record-file "$RECORD_FILE" --refresh-interval 0.3 --max-iterations 25 --tail 120 &
WATCH_PID=$!
sleep 1
run "${CLI[@]}" capstone-produce --topic "$ORDERS_TOPIC" --count 40 --interval-ms 10 --key-space 2 --adaptive-min-messages 8 --adaptive-hot-threshold 0.15 --adaptive-max-shards 8 --guardrail-type pid --snapshot-file configs/slo_snapshots.json --record-file "$RECORD_FILE"
wait "$WATCH_PID" || true

run_step "Replay captured timeline" "${CLI[@]}" flight-replay --record-file "$RECORD_FILE" --speed 12 --max-events 35

run_step "Schema risk scan (JSON + Markdown output)" "${CLI[@]}" schema-risk-scan --old-schema schemas/order_event_v1.json --new-schema schemas/order_event_v2.json --registry configs/downstream_registry.json --output-json "$RESULTS_DIR/ta_schema_risk_report.json" --output-markdown "$RESULTS_DIR/ta_schema_risk_report.md"

run_step "SLO guardrail evaluation" "${CLI[@]}" slo-guardrail-eval --snapshot-file configs/slo_snapshots.json --max-p99-latency-ms 200 --max-backlog 1000 --max-error-rate 0.05 --soft-limit-ratio 0.8

run_step "Final status snapshot" "${CLI[@]}" status --namespace "${TENANT}/${NAMESPACE}" --topic "${TENANT}/${NAMESPACE}/${ORDERS_TOPIC_SHORT}"

announce "Artifacts"
echo "- Log file: $LOG_FILE" | tee -a "$LOG_FILE"
echo "- Flight recording: $RECORD_FILE" | tee -a "$LOG_FILE"
echo "- Schema JSON report: $RESULTS_DIR/ta_schema_risk_report.json" | tee -a "$LOG_FILE"
echo "- Schema Markdown report: $RESULTS_DIR/ta_schema_risk_report.md" | tee -a "$LOG_FILE"

echo "Showcase completed successfully." | tee -a "$LOG_FILE"
