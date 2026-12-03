#!/usr/bin/env bash
# Import Ben's paper-reuse classifications into the staging DANDI classification
# tables (Cloud SQL). See airflow/dags/utils/import_classifications.py for what
# is imported: each classification goes onto the citation links staging already
# has; a current classification of ours is never replaced.
#
# 1. From your machine, upload the cache folder into the bucket once (skips the
#    macOS "._" files):
#      gcloud storage rsync "C:\Users\<you>\Downloads\classification_caches" \
#        gs://neuro-d3-staging-paper-mapping/_imports/ben-classification-cache --recursive --exclude="(^|/)\._"
# 2. Run this on the VM:
#      gcloud compute ssh neuro-d3-airflow --zone us-west1-a --tunnel-through-iap \
#        --command "sudo bash /opt/neuro-d3/deploy/gcp/staging/import-classifications.sh"
#
# The bucket is mounted in the Airflow containers at /opt/airflow/output, so
# the upload is at /opt/airflow/output/_imports/ben-classification-cache there.
#
# The import runs in the background on the VM, so a dropped SSH session does
# not stop it. Run the same command again to see its progress ("Iterated
# through N% of ..."), or its result once it has finished. DAGs keep running.
# Safe to re-run: after a paper-mapping run has found more citation links,
# a re-run attaches the classifications that now have one (rm the log first,
# as the finished-run message says).
set -euo pipefail

COMPOSE="${COMPOSE:-/opt/neuro-d3/deploy/gcp/staging/airflow-compose.sh}"
SERVICE="${SERVICE:-airflow-scheduler}"
IMPORT_NAME="${IMPORT_NAME:-ben-classification-cache}"
IMPORT_DIR="/opt/airflow/output/_imports/$IMPORT_NAME"
STATE_DIR="${STATE_DIR:-/var/lib/neuro-d3/import-classifications}"
LOG="$STATE_DIR/$IMPORT_NAME.log"
LOCK="$STATE_DIR/$IMPORT_NAME.lock"

say()  { printf '\n== %s\n' "$*"; }
fail() { printf '\nERROR: %s\n' "$*" >&2; exit 1; }
in_airflow() { bash "$COMPOSE" exec -T "$SERVICE" bash -c "cd /opt/airflow/dags && $1" </dev/null; }

mkdir -p "$STATE_DIR"

# One lock, taken here and held to the end: through the checks below and then,
# because the background import inherits fd 9, until that import exits. A
# second invocation meanwhile only reports progress; it never touches the log
# or starts a second import.
exec 9>"$LOCK"
if ! flock -n 9; then
  say "Import of $IMPORT_NAME is running"
  grep -E '^Iterated through' "$LOG" | tail -n 1 || echo "(starting; no progress line yet)"
  echo "Run this command again to check progress. Full log on the VM: $LOG"
  exit 0
fi

# A finished run left its result in the log: show it.
if [[ -f "$LOG" ]] && grep -q '^result:' "$LOG"; then
  say "Import of $IMPORT_NAME already ran"
  grep -E '^Iterated through' "$LOG" | tail -n 1 || true
  grep -E '^(result:|ERROR)' "$LOG"
  echo "To run it again (it only adds what is still missing): sudo rm $LOG, then run this command."
  exit 0
fi

say "1/3 Checking the deployed code"
in_airflow "python -m utils.import_classifications --help >/dev/null" \
  || fail "utils/import_classifications.py is not in the deployed DAGs. Merge the PR and let the staging deploy finish first."
echo "ok"

say "2/3 Checking the uploaded caches"
count="$(in_airflow "test -d '$IMPORT_DIR/.fulltext_classification_cache' && find '$IMPORT_DIR' -mindepth 2 -maxdepth 2 -type f -name '*.json' | wc -l")" \
  || fail "$IMPORT_DIR/.fulltext_classification_cache not found. Upload the caches first (step 1 at the top of this script)."
[[ "$count" =~ ^[0-9]+$ && "$count" -gt 0 ]] || fail "$IMPORT_DIR has no .json files"
echo "$count JSON files in gs://neuro-d3-staging-paper-mapping/_imports/$IMPORT_NAME"

say "3/3 Starting the import in the background"
nohup bash "$COMPOSE" exec -T "$SERVICE" bash -c \
  "cd /opt/airflow/dags && python -W ignore -m utils.import_classifications '$IMPORT_DIR' --apply --name '$IMPORT_NAME' --label 'Ben classifications on staging'" \
  </dev/null >"$LOG" 2>&1 &
pid=$!
sleep 5
# Still running is the usual case. If it has exited already, its exit status
# says how: a traceback or a docker error exits nonzero without an ERROR line.
if ! kill -0 "$pid" 2>/dev/null; then
  status=0
  wait "$pid" || status=$?
  if [[ "$status" -ne 0 ]]; then
    cat "$LOG" >&2
    fail "the import stopped at once with exit status $status (log above)"
  fi
  say "Import finished already"
  grep -E '^(Iterated through|result:)' "$LOG" | tail -n 2
  exit 0
fi
echo "Started. It prints a line every 5%; run this same command again to see the latest."
echo "Log on the VM: $LOG"
