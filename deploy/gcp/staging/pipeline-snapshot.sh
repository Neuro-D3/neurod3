#!/usr/bin/env bash
# Pipeline totals per archive on staging (airflow/dags/utils/pipeline_snapshot.py):
# datasets with a primary paper, primary papers, citation links, classified pairs.
#
#   sudo bash /opt/neuro-d3/deploy/gcp/staging/pipeline-snapshot.sh           # print current totals
#   sudo bash /opt/neuro-d3/deploy/gcp/staging/pipeline-snapshot.sh <label>   # print and store under <label>
#   sudo bash /opt/neuro-d3/deploy/gcp/staging/pipeline-snapshot.sh --json    # every stored snapshot, as JSON
#
# From your machine, wrap it in:
#   gcloud compute ssh neuro-d3-airflow --zone us-west1-a --tunnel-through-iap --command "<the line above>"
set -euo pipefail

COMPOSE="${COMPOSE:-/opt/neuro-d3/deploy/gcp/staging/airflow-compose.sh}"
SERVICE="${SERVICE:-airflow-scheduler}"

case "${1:-}" in
  "")     args="" ;;
  --json) args="--json" ;;
  -*)     echo "ERROR: unknown option $1" >&2; exit 1 ;;
  *)      [[ "$1" =~ ^[A-Za-z0-9._-]+$ ]] || { echo "ERROR: label may hold letters, digits, . _ - only" >&2; exit 1; }
          args="--label $1" ;;
esac
bash "$COMPOSE" exec -T "$SERVICE" bash -c "cd /opt/airflow/dags && python -W ignore -m utils.pipeline_snapshot $args" </dev/null
