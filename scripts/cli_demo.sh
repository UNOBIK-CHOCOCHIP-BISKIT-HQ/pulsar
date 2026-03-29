#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

export PYTHONPATH="$ROOT_DIR/src"
CLI=(python -m pulsar_lab.cli)

TENANT="${TENANT:-acme}"
NAMESPACE="${NAMESPACE:-retail}"
TOPIC_SHORT="${TOPIC_SHORT:-orders}"
TYPED_TOPIC_SHORT="${TYPED_TOPIC_SHORT:-orders_typed}"
TOPIC="persistent://${TENANT}/${NAMESPACE}/${TOPIC_SHORT}"
TYPED_TOPIC="persistent://${TENANT}/${NAMESPACE}/${TYPED_TOPIC_SHORT}"

INTERACTIVE=1
if [[ "${DEMO_NON_INTERACTIVE:-0}" == "1" ]]; then
  INTERACTIVE=0
fi
if [[ ! -t 0 ]]; then
  INTERACTIVE=0
fi

mkdir -p logs
LOG_FILE="logs/cli-demo-$(date +%Y%m%d-%H%M%S).log"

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
    printf "[demo] %s\nPress Enter to run this step, or type q to quit: " "$title"
    read -r choice
    case "$choice" in
      "")
        return 0
        ;;
      q|Q|quit|QUIT)
        echo "Exiting demo at your request." | tee -a "$LOG_FILE"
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

echo "Running Pulsar CLI demo. Logs: $LOG_FILE" | tee -a "$LOG_FILE"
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

echo "Docker daemon is running." | tee -a "$LOG_FILE"

echo "Checking Python dependencies..." | tee -a "$LOG_FILE"
python - <<'PY'
import importlib
mods = ["pulsar", "requests"]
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

run_step "Bootstrap JSON topic" "${CLI[@]}" bootstrap --tenant "$TENANT" --namespace "$NAMESPACE" --topic "$TOPIC_SHORT" --partitions 4
run_step "Bootstrap typed topic" "${CLI[@]}" bootstrap --tenant "$TENANT" --namespace "$NAMESPACE" --topic "$TYPED_TOPIC_SHORT" --partitions 2

run_step "Produce JSON events" "${CLI[@]}" produce --topic "$TOPIC" --count 8 --interval-ms 50 --compression lz4
run_step "Consume JSON events" "${CLI[@]}" consume --topic "$TOPIC" --subscription orders-sub --consumer-type shared --max-messages 8 --initial-position earliest

run_step "Produce typed OrderEvent records" "${CLI[@]}" produce-orders --topic "$TYPED_TOPIC" --count 6 --interval-ms 20
run_step "Consume typed OrderEvent records" "${CLI[@]}" consume-orders --topic "$TYPED_TOPIC" --subscription typed-orders-sub --max-messages 6

announce "Completed"
echo "Demo completed successfully." | tee -a "$LOG_FILE"
