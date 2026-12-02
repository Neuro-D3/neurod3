#!/usr/bin/env bash
# Move tool and specification papers (MNE-BIDS, EEG-BIDS, BIDS, ...) out of the
# primary-paper tables on staging, then re-map the datasets this leaves without
# a primary paper. See airflow/dags/utils/tool_papers.py for the DOI list and
# airflow/dags/utils/tool_paper_cleanup.py for the move itself.
#
# Run from your machine:
#   gcloud compute ssh neuro-d3-airflow --zone us-west1-a --tunnel-through-iap \
#     --command "sudo bash /opt/neuro-d3/deploy/gcp/staging/tool-paper-cleanup.sh"
#
# Steps, each checked; the script stops at the first failure:
#   1. The deployed code has the cleanup module (the PR is merged and deployed).
#   2. List what would move.
#   3. Pause the DAGs that write these tables (the four paper-mapping DAGs and
#      paper_reuse_classification), then stop if any of them has a run queued
#      or running: such a run may already hold tool-paper pairs and write them
#      back after the move. Stop those runs in the Airflow UI (staging runs are
#      disposable) or let them finish, then run this again.
#   4. Move. Nothing is deleted: rows go to the *_tool_paper_* tables, and a
#      dataset left with no primary paper gets papers = NULL. If a tool table
#      already holds a row with the same key, nothing moves and the script stops.
#   5. Put each DAG's pause state back as it was (also on any failure).
#   6. Trigger each archive's paper-mapping DAG for exactly the datasets waiting
#      for a re-map (dataset_ids).
#   7. List again: expect nothing left to move.
#
# Safe to re-run. Rows are found by tool DOI in every table, and the datasets
# to re-map are read from the database each time (tool paper mapped and papers
# still NULL), so a re-run picks up whatever an earlier one left.
set -euo pipefail

COMPOSE="${COMPOSE:-/opt/neuro-d3/deploy/gcp/staging/airflow-compose.sh}"
SERVICE="${SERVICE:-airflow-scheduler}"
WRITERS=(dandi_paper_mapping openneuro_paper_mapping crcns_paper_mapping sparc_paper_mapping paper_reuse_classification)

say()  { printf '\n== %s\n' "$*"; }
fail() { printf '\nERROR: %s\n' "$*" >&2; exit 1; }

# Run a command in the scheduler container, from the DAGs folder.
in_airflow() { bash "$COMPOSE" exec -T "$SERVICE" bash -c "cd /opt/airflow/dags && $1"; }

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
trap restore_pauses EXIT

say "1/7 Checking the deployed code"
in_airflow "test -f utils/tool_paper_cleanup.py && test -f utils/tool_papers.py" \
  || fail "utils/tool_paper_cleanup.py is not in the deployed DAGs. Merge the tool-papers PR and let the staging deploy finish first."
in_airflow "grep -q ToolPaperConflict utils/tool_paper_cleanup.py && python -m utils.tool_paper_cleanup --help | grep -q -- --remap-json" \
  || fail "the deployed cleanup module is older than this script. Let the staging deploy finish first."
echo "ok"

say "2/7 Tool papers stored as primary papers"
in_airflow "python -m utils.tool_paper_cleanup" || fail "listing failed"

say "3/7 Pausing the DAGs that write these tables"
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
  fail "runs still queued or running: ${busy[*]}. They may write tool-paper rows back after the move. Stop them in the Airflow UI (Browse -> DAG Runs -> mark failed) or let them finish, then run this script again. Nothing was moved."
fi
echo "no runs in progress"

say "4/7 Moving them to the tool-paper tables"
in_airflow "python -m utils.tool_paper_cleanup --apply" || fail "move failed; nothing was committed (see the message above)"

say "5/7 Restoring pause states"
restore_pauses
echo "ok"

say "6/7 Re-mapping datasets left without a primary paper"
remap_json="$(in_airflow "python -m utils.tool_paper_cleanup --remap-json" | tail -n 1)" \
  || fail "could not read the datasets to re-map"
echo "$remap_json" | grep -q '^{' || fail "unexpected output from --remap-json: $remap_json"

# One line per archive: "<prefix> <comma-separated ids> <count>".
archives="$(printf '%s' "$remap_json" | python3 -c '
import json, sys
for prefix, ids in json.load(sys.stdin).items():
    print(prefix, ",".join(ids), len(ids))
')" || fail "could not parse $remap_json"

if [[ -z "$archives" ]]; then
  echo "nothing to re-map"
else
  while read -r prefix ids count; do
    dag="${prefix}_paper_mapping"
    active="$(active_runs "$dag")" || fail "could not list runs of $dag"
    if [[ "$active" != "0" ]]; then
      echo "$dag: $count dataset(s) waiting, but $active run(s) already queued or running; not triggering another. Re-run this script once it finishes if any are left."
      continue
    fi
    conf="$(python3 -c 'import json, sys; print(json.dumps({"dataset_ids": sys.argv[1].split(",")}))' "$ids")"
    in_airflow "airflow dags trigger $dag --conf '$conf'" >/dev/null || fail "could not trigger $dag"
    echo "$dag: triggered for $count dataset(s)"
    if [[ "$(is_paused "$dag")" == "true" ]]; then
      echo "  WARNING: $dag is paused, so this run stays queued until you unpause it in the Airflow UI."
    fi
  done <<< "$archives"
fi

say "7/7 Checking nothing is left to move"
left="$(in_airflow "python -m utils.tool_paper_cleanup" | tail -n 1)" || fail "re-check failed"
echo "$left"
[[ "$left" == "nothing to move" ]] || fail "tool-paper rows still in the primary tables after the move"

say "Done"
echo "Tool papers are out of the primary tables. Re-map progress: Airflow UI -> *_paper_mapping runs."
