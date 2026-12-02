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
#   3. Move it. Nothing is deleted: rows go to the *_tool_paper_* tables, and a
#      dataset left with no primary paper gets papers = NULL.
#   4. Trigger each archive's paper-mapping DAG for exactly those datasets
#      (dataset_ids), unless a run of that DAG is already queued or running.
#   5. List again: expect nothing left to move.
#
# Safe to re-run. The datasets to re-map are read from the database each time
# (tool paper mapped and papers still NULL), so a re-run after a failed trigger
# triggers again, and one after the re-map finished triggers nothing.
#
# Staging DAG runs are disposable; the script doesn't wait for the re-map.
set -euo pipefail

COMPOSE="${COMPOSE:-/opt/neuro-d3/deploy/gcp/staging/airflow-compose.sh}"
SERVICE="${SERVICE:-airflow-scheduler}"

say()  { printf '\n== %s\n' "$*"; }
fail() { printf '\nERROR: %s\n' "$*" >&2; exit 1; }

# Run a command in the scheduler container, from the DAGs folder.
in_airflow() { bash "$COMPOSE" exec -T "$SERVICE" bash -c "cd /opt/airflow/dags && $1"; }

say "1/5 Checking the deployed code"
in_airflow "test -f utils/tool_paper_cleanup.py && test -f utils/tool_papers.py" \
  || fail "utils/tool_paper_cleanup.py is not in the deployed DAGs. Merge the tool-papers PR and let the staging deploy finish first."
in_airflow "python -m utils.tool_paper_cleanup --help | grep -q -- --remap-json" \
  || fail "the deployed cleanup module is older than this script (no --remap-json). Let the staging deploy finish first."
echo "ok"

say "2/5 Tool papers stored as primary papers"
in_airflow "python -m utils.tool_paper_cleanup" || fail "listing failed"

say "3/5 Moving them to the tool-paper tables"
in_airflow "python -m utils.tool_paper_cleanup --apply" || fail "move failed (the transaction was not committed)"

say "4/5 Re-mapping datasets left without a primary paper"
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
    paused="$(in_airflow "airflow dags details $dag -o json" | python3 -c '
import json, sys
d = json.loads(sys.stdin.read()); d = d[0] if isinstance(d, list) else d
print(str(d.get("is_paused")).lower())
')" || fail "could not read $dag (is the DAG loaded?)"

    active="$(in_airflow "airflow dags list-runs $dag --state running -o json; airflow dags list-runs $dag --state queued -o json" \
      | python3 -c '
import json, sys
n = 0
for line in sys.stdin:
    line = line.strip()
    if line.startswith("["):
        n += len(json.loads(line))
print(n)
')" || fail "could not list runs of $dag"

    if [[ "$active" != "0" ]]; then
      echo "$dag: $count dataset(s) waiting, but $active run(s) already queued or running; not triggering another. Re-run this script once it finishes if any are left."
      continue
    fi

    conf="$(python3 -c 'import json, sys; print(json.dumps({"dataset_ids": sys.argv[1].split(",")}))' "$ids")"
    in_airflow "airflow dags trigger $dag --conf '$conf'" >/dev/null || fail "could not trigger $dag"
    echo "$dag: triggered for $count dataset(s)"
    if [[ "$paused" == "true" ]]; then
      echo "  WARNING: $dag is paused, so this run stays queued until you unpause it in the Airflow UI."
    fi
  done <<< "$archives"
fi

say "5/5 Checking nothing is left to move"
left="$(in_airflow "python -m utils.tool_paper_cleanup" | tail -n 1)" || fail "re-check failed"
echo "$left"
[[ "$left" == "nothing to move" ]] || fail "tool papers still stored as primary papers after the move"

say "Done"
echo "Tool papers are out of the primary tables. Re-map progress: Airflow UI -> *_paper_mapping runs."
