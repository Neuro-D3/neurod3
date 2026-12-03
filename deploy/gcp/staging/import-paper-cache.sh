#!/usr/bin/env bash
# Import a paper-text cache made elsewhere (Ben's run) into the staging cache,
# gs://neuro-d3-staging-paper-mapping/paper_text_fetcher/. See
# airflow/dags/utils/import_paper_cache.py for what is imported: full-text
# entries we lack, or where ours is metadata only. Full text we already have is
# never overwritten.
#
# 1. From your machine, upload the cache folder into the bucket once (skips the
#    macOS "._" files):
#      gcloud storage rsync "C:\Users\<you>\Downloads\paper_cache\.paper_cache" \
#        gs://neuro-d3-staging-paper-mapping/_imports/ben-paper-cache --recursive --exclude="(^|/)\._"
# 2. Run this on the VM:
#      gcloud compute ssh neuro-d3-airflow --zone us-west1-a --tunnel-through-iap \
#        --command "sudo bash /opt/neuro-d3/deploy/gcp/staging/import-paper-cache.sh"
#
# The bucket is mounted in the Airflow containers at /opt/airflow/output, so
# the upload is at /opt/airflow/output/_imports/ben-paper-cache there.
#
# The import runs in the background on the VM (it reads and writes tens of
# thousands of files through gcsfuse, which takes a while), so a dropped SSH
# session does not stop it. Run the same command again to see its progress
# ("Iterated through N% of ..."), or its result once it has finished. DAGs keep
# running: the cache only gains files. Safe to re-run after it finishes; a
# second import finds nothing left to do.
set -euo pipefail

COMPOSE="${COMPOSE:-/opt/neuro-d3/deploy/gcp/staging/airflow-compose.sh}"
SERVICE="${SERVICE:-airflow-scheduler}"
IMPORT_NAME="${IMPORT_NAME:-ben-paper-cache}"
IMPORT_DIR="/opt/airflow/output/_imports/$IMPORT_NAME"
STATE_DIR="${STATE_DIR:-/var/lib/neuro-d3/import-paper-cache}"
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
in_airflow "python -m utils.import_paper_cache --help >/dev/null" \
  || fail "utils/import_paper_cache.py is not in the deployed DAGs. Merge the PR and let the staging deploy finish first."
echo "ok"

say "2/3 Checking the uploaded cache"
count="$(in_airflow "test -d '$IMPORT_DIR' && find '$IMPORT_DIR' -maxdepth 1 -type f -name '*.json' | wc -l")" \
  || fail "$IMPORT_DIR not found. Upload the cache first (step 1 at the top of this script)."
[[ "$count" =~ ^[0-9]+$ && "$count" -gt 0 ]] || fail "$IMPORT_DIR has no .json files"
echo "$count JSON files in gs://neuro-d3-staging-paper-mapping/_imports/$IMPORT_NAME"

say "3/3 Starting the import in the background"
nohup bash "$COMPOSE" exec -T "$SERVICE" bash -c \
  "cd /opt/airflow/dags && python -W ignore -m utils.import_paper_cache '$IMPORT_DIR' --apply --label 'Ben paper cache on staging'" \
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
