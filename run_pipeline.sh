#!/usr/bin/env bash
# ============================================================
# run_pipeline.sh
# Query transformation layer: maps logical query name →
# Airflow DAG ID → triggers the DAG via Airflow CLI.
#
# Usage:
#   ./run_pipeline.sh <query_name>
#
# Supported query names:
#   top_callers     → top_callers_by_spend_dag
#   tower_heatmap   → tower_utilization_heatmap_dag
#   anomalous_calls → anomalous_call_detection_dag
#   revenue_recon   → revenue_reconciliation_dag
# ============================================================
set -euo pipefail

# ── Colour helpers ──────────────────────────────────────────
RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'
CYAN='\033[0;36m'; NC='\033[0m'
info()  { echo -e "${CYAN}[pipeline]${NC} $*"; }
ok()    { echo -e "${GREEN}[pipeline]${NC} $*"; }
warn()  { echo -e "${YELLOW}[pipeline]${NC} $*"; }
error() { echo -e "${RED}[pipeline] ERROR:${NC} $*"; exit 1; }

# ── Validate argument ───────────────────────────────────────
if [[ $# -lt 1 ]]; then
  echo "Usage: $0 <query_name>"
  echo ""
  echo "Supported queries:"
  echo "  top_callers     → top_callers_by_spend_dag"
  echo "  tower_heatmap   → tower_utilization_heatmap_dag"
  echo "  anomalous_calls → anomalous_call_detection_dag"
  echo "  revenue_recon   → revenue_reconciliation_dag"
  exit 1
fi

QUERY_NAME="$1"

# ── Query → DAG mapping ─────────────────────────────────────
declare -A DAG_MAP=(
  [top_callers]="top_callers_by_spend_dag"
  [tower_heatmap]="tower_utilization_heatmap_dag"
  [anomalous_calls]="anomalous_call_detection_dag"
  [revenue_recon]="revenue_reconciliation_dag"
)

if [[ -z "${DAG_MAP[$QUERY_NAME]+_}" ]]; then
  error "Unknown query: '$QUERY_NAME'. Supported: ${!DAG_MAP[*]}"
fi

DAG_ID="${DAG_MAP[$QUERY_NAME]}"
RUN_ID="$(date +%Y%m%d_%H%M%S)"

info "Query      : $QUERY_NAME"
info "DAG ID     : $DAG_ID"
info "Run ID     : $RUN_ID"

# ── Airflow container detection ─────────────────────────────
AIRFLOW_CONTAINER="${AIRFLOW_CONTAINER:-airflow}"

# Check the container is running
if ! docker ps --format '{{.Names}}' | grep -q "^${AIRFLOW_CONTAINER}$"; then
  error "Airflow container '${AIRFLOW_CONTAINER}' is not running. Run 'docker-compose up -d' first."
fi

# ── Wait until Airflow health endpoint is ready ─────────────
info "Waiting for Airflow to be healthy…"
MAX_WAIT=120
ELAPSED=0
until docker exec "${AIRFLOW_CONTAINER}" curl -sf http://localhost:8080/health >/dev/null 2>&1; do
  sleep 5
  ELAPSED=$((ELAPSED + 5))
  if [[ $ELAPSED -ge $MAX_WAIT ]]; then
    error "Airflow did not become healthy within ${MAX_WAIT}s."
  fi
  warn "  Still waiting… (${ELAPSED}s)"
done
ok "Airflow is healthy."

# ── Trigger the DAG ─────────────────────────────────────────
info "Triggering DAG '${DAG_ID}' with run_id='${RUN_ID}'…"

docker exec "${AIRFLOW_CONTAINER}" bash -c \
  "export PATH=/home/airflow/spark/bin:\$PATH && \
   airflow dags trigger \
     -r '${RUN_ID}' \
     --conf '{\"run_id\":\"${RUN_ID}\"}' \
     '${DAG_ID}'"

ok "DAG triggered successfully."
info "Monitor at: http://localhost:8080/dags/${DAG_ID}/grid"

# ── Poll for DAG run completion ─────────────────────────────
info "Polling for DAG run completion (up to 60 min)…"
MAX_POLL=3600
POLL_INTERVAL=15
ELAPSED=0

while [[ $ELAPSED -lt $MAX_POLL ]]; do
  sleep $POLL_INTERVAL
  ELAPSED=$((ELAPSED + POLL_INTERVAL))

  STATE=$(docker exec "${AIRFLOW_CONTAINER}" bash -c \
    "airflow dags list-runs -d '${DAG_ID}' --output json 2>/dev/null | \
     python3 -c \"
import json, sys
runs = json.load(sys.stdin)
matches = [r for r in runs if r.get('run_id') == '${RUN_ID}']
print(matches[0]['state'] if matches else 'unknown')
\" 2>/dev/null || echo 'unknown'")

  info "  DAG state: ${STATE}  (elapsed: ${ELAPSED}s)"

  case "$STATE" in
    success)
      ok "DAG run '${RUN_ID}' completed successfully!"
      break
      ;;
    failed)
      error "DAG run '${RUN_ID}' FAILED. Check logs at http://localhost:8080"
      ;;
    running|queued|unknown)
      # keep polling
      ;;
    *)
      warn "Unexpected state '${STATE}', continuing to poll…"
      ;;
  esac
done

if [[ $ELAPSED -ge $MAX_POLL ]]; then
  error "DAG run timed out after ${MAX_POLL}s."
fi

# ── Output location summary ──────────────────────────────────
declare -A OUTPUT_MAP=(
  [top_callers]="top_callers_by_spend"
  [tower_heatmap]="tower_utilization_heatmap"
  [anomalous_calls]="anomalous_call_detection"
  [revenue_recon]="revenue_reconciliation"
)

OUTPUT_SUBDIR="${OUTPUT_MAP[$QUERY_NAME]}"
ok "Pipeline complete."
info "Output dir : /output/${OUTPUT_SUBDIR}/${RUN_ID}/"
info "Manifest   : /output/${OUTPUT_SUBDIR}/${RUN_ID}/_MANIFEST.json"
