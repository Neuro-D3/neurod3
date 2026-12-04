#!/usr/bin/env bash
# DANDI primary papers on staging: remove the papers that are not a dandiset's
# own, then map only the dandisets that are missing a paper we now know of
# (bioRxiv / Describes links the resolver used to drop, and reviewer-confirmed
# papers from find_reuse). See airflow/dags/utils/dandi_primary_fix.py.
#
# Run from your machine, and again once the mapping run it starts has finished:
#   gcloud compute ssh neuro-d3-airflow --zone us-west1-a --tunnel-through-iap \
#     --command "sudo bash /opt/neuro-d3/deploy/gcp/staging/dandi-primary-fix.sh"
#
# Steps, each checked; the script stops at the first failure:
#   1. The deployed code has the fix (the PR is merged and deployed).
#   2. Store the totals as snapshot "before-primary-fix" (first run only).
#   3. List the rows to delete and the dandisets to map.
#   4. Pause the DAGs that write these tables (dandi_paper_mapping and
#      paper_reuse_classification), and stop if either has a run queued or
#      running: it could write the excluded rows back. Stop those runs in the
#      Airflow UI (staging runs are disposable) or let them finish, then run
#      this again. Also stop if a classification import is running
#      (import-classifications.sh); its lock is held until the delete is done.
#   5. Delete the excluded rows (mapping, citation links, classifications of
#      exactly those dandiset/paper pairs).
#   6. Put each DAG's pause state back as it was (also on any failure).
#   7. Trigger dandi_paper_mapping for exactly the dandisets missing a paper,
#      or whose paper is stored but its citing papers were not fetched
#      (dataset_ids), not the whole archive.
#   8. When nothing is left to map and no mapping run is in progress: store the
#      totals as snapshot "after-primary-fix" and print the next command.
#
# FINISH=1 skips step 7's trigger, for dandisets whose paper a mapping run
# cannot store (it says which), and goes on to step 8.
#
# Safe to re-run: the rows to delete and the dandisets to map are read from the
# database each time, and each snapshot is stored once.
set -euo pipefail

COMPOSE="${COMPOSE:-/opt/neuro-d3/deploy/gcp/staging/airflow-compose.sh}"
SERVICE="${SERVICE:-airflow-scheduler}"
MAPPING_DAG=dandi_paper_mapping
WRITERS=("$MAPPING_DAG" paper_reuse_classification)
# Lock files of import-classifications.sh: held while an import runs.
IMPORT_LOCK_DIR="${IMPORT_LOCK_DIR:-/var/lib/neuro-d3/import-classifications}"

say()  { printf '\n== %s\n' "$*"; }
fail() { printf '\nERROR: %s\n' "$*" >&2; exit 1; }

# Run a command in the scheduler container, from the DAGs folder.
in_airflow() { bash "$COMPOSE" exec -T "$SERVICE" bash -c "cd /opt/airflow/dags && $1" </dev/null; }

# "true" / "false": is the DAG paused?
is_paused() {
  in_airflow "airflow dags details $1 -o json" | python3 -c '
import json, sys
d = json.loads(sys.stdin.read()); d = d[0] if isinstance(d, list) else d
print(str(d.get("is_paused")).lower())
'
}

# Number of queued + running runs of a DAG. Either query failing fails the call.
active_runs() {
  in_airflow "airflow dags list-runs $1 --state running -o json && airflow dags list-runs $1 --state queued -o json" \
    | python3 -c '
import json, sys
n = 0
for line in sys.stdin:
    line = line.strip()
    if line.startswith("["):
        n += len(json.loads(line))
print(n)
'
}

# DAGs this script paused; put back on exit, whatever happens.
PAUSED_BY_US=()
restore_pauses() {
  local dag
  for dag in "${PAUSED_BY_US[@]}"; do
    if in_airflow "airflow dags unpause $dag" >/dev/null; then
      echo "unpaused $dag"
    else
      echo "WARNING: could not unpause $dag; unpause it in the Airflow UI." >&2
    fi
  done
  PAUSED_BY_US=()
}

# A running classification import read the citation links when it started and
# would write classifications for the excluded pairs back after the delete.
# Take each import's lock (import-classifications.sh holds it while it runs)
# and keep it until the delete has committed; fail if one is held.
IMPORT_LOCK_FDS=()
lock_imports() {
  local lock fd
  shopt -s nullglob
  for lock in "$IMPORT_LOCK_DIR"/*.lock; do
    exec {fd}>>"$lock"
    if ! flock -n "$fd"; then
      exec {fd}>&-
      shopt -u nullglob
      return 1
    fi
    IMPORT_LOCK_FDS+=("$fd")
  done
  shopt -u nullglob
}
unlock_imports() {
  local fd
  for fd in "${IMPORT_LOCK_FDS[@]}"; do exec {fd}>&-; done
  IMPORT_LOCK_FDS=()
}
trap 'unlock_imports; restore_pauses' EXIT

say "1/8 Checking the deployed code"
in_airflow "python -W ignore -m utils.dandi_primary_fix --help | grep -q -- --remap-json && python -W ignore -m utils.pipeline_snapshot --help | grep -q -- --once" \
  || fail "utils/dandi_primary_fix.py or utils/pipeline_snapshot.py is not in the deployed DAGs. Merge the PR and let the staging deploy finish first."
echo "ok"

say "2/8 Totals before"
in_airflow "python -W ignore -m utils.pipeline_snapshot --label before-primary-fix --once" || fail "snapshot failed"

say "3/8 Rows to delete, dandisets to map"
listing="$(in_airflow "python -W ignore -m utils.dandi_primary_fix")" || fail "listing failed"
echo "$listing"

if ! grep -q '^nothing to delete$' <<< "$listing"; then
  say "4/8 Pausing the DAGs that write these tables"
  for dag in "${WRITERS[@]}"; do
    paused="$(is_paused "$dag")" || fail "could not read $dag (is the DAG loaded?)"
    if [[ "$paused" == "false" ]]; then
      in_airflow "airflow dags pause $dag" >/dev/null || fail "could not pause $dag"
      PAUSED_BY_US+=("$dag")
      echo "paused $dag"
    else
      echo "$dag was already paused"
    fi
  done
  busy=()
  for dag in "${WRITERS[@]}"; do
    n="$(active_runs "$dag")" || fail "could not list runs of $dag"
    [[ "$n" == "0" ]] || busy+=("$dag ($n)")
  done
  if (( ${#busy[@]} )); then
    fail "runs still queued or running: ${busy[*]}. They may write the excluded rows back. Stop them in the Airflow UI (Browse -> DAG Runs -> mark failed) or let them finish, then run this script again. Nothing was deleted."
  fi
  echo "no runs in progress"
  lock_imports || fail "a classification import (import-classifications.sh) is running. It would write classifications for the excluded rows back. Wait for it to finish (run that script again to see its progress), then run this script again. Nothing was deleted."
  echo "no classification import in progress"

  say "5/8 Deleting the excluded rows"
  in_airflow "python -W ignore -m utils.dandi_primary_fix --apply" || fail "delete failed; nothing was committed"
  unlock_imports

  say "6/8 Restoring pause states"
  restore_pauses
  echo "ok"
else
  say "4-6/8 Nothing to delete: skipped"
fi

say "7/8 Mapping the dandisets that are missing a paper"
remap_json="$(in_airflow "python -W ignore -m utils.dandi_primary_fix --remap-json" | tail -n 1)" \
  || fail "could not read the dandisets to map"
[[ "$remap_json" == \[* ]] || fail "unexpected output from --remap-json: $remap_json"
count="$(python3 -c 'import json, sys; print(len(json.loads(sys.argv[1])))' "$remap_json")" || fail "could not parse $remap_json"
active="$(active_runs "$MAPPING_DAG")" || fail "could not list runs of $MAPPING_DAG"

if [[ "$count" != "0" && "$active" != "0" ]]; then
  echo "$count dandiset(s) waiting, and $active $MAPPING_DAG run(s) queued or running; not triggering another."
  echo "Run this script again once it has finished (Airflow UI -> $MAPPING_DAG)."
  exit 0
fi
if [[ "$count" != "0" && "${FINISH:-0}" == "1" ]]; then
  echo "FINISH=1: leaving $count dandiset(s) unmapped: $remap_json"
elif [[ "$count" != "0" ]]; then
  in_airflow "airflow dags trigger $MAPPING_DAG --conf '{\"dataset_ids\": $remap_json}'" >/dev/null \
    || fail "could not trigger $MAPPING_DAG"
  echo "$MAPPING_DAG: triggered for $count dandiset(s): $remap_json"
  if [[ "$(is_paused "$MAPPING_DAG")" == "true" ]]; then
    echo "WARNING: $MAPPING_DAG is paused, so this run stays queued until you unpause it in the Airflow UI."
  fi
  echo "Run this script again once the run has finished, to record the totals after."
  echo "A dandiset whose paper or citing papers the run could not store is triggered again then; if the"
  echo "same ones keep coming back, look at that run's log for them, and finish with"
  echo "FINISH=1 in front of the script (sudo FINISH=1 bash ...) to record the totals anyway."
  exit 0
else
  echo "nothing left to map"
fi
if [[ "$active" != "0" ]]; then
  echo "$active $MAPPING_DAG run(s) still queued or running. Run this script again once finished, to record the totals after."
  exit 0
fi

say "8/8 Totals after"
in_airflow "python -W ignore -m utils.pipeline_snapshot --label after-primary-fix --once" || fail "snapshot failed"

say "Done"
echo "Next: attach Ben's classifications to the new citation links:"
echo "  sudo rm -f /var/lib/neuro-d3/import-classifications/ben-classification-cache.log"
echo "  sudo bash /opt/neuro-d3/deploy/gcp/staging/import-classifications.sh"
echo "then, when it shows its result line, record the totals:"
echo "  sudo bash /opt/neuro-d3/deploy/gcp/staging/pipeline-snapshot.sh after-classification-reimport"
