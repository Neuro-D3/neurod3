"""
Map datasets again after a reviewer confirms their primary paper.

A reviewer confirms a paper in the "Primary paper review" tab of the Paper
Mapping dashboard (``primary_paper_candidates.review_call = 'primary'``). The
DANDI resolver reads those calls (utils/paper_resolution.py,
``reviewed_calls``), but the daily mapping run only maps datasets it has not
mapped yet, so a confirmed dataset needs a targeted run. Daily, this DAG:

  1. select      confirmed datasets whose confirmed paper is not in the paper
                 map yet and that were confirmed since they were last applied
                 (utils.primary_paper_reviews.datasets_to_apply); skips the
                 rest of the run when there are none;
  2. map         runs ``dandi_paper_mapping`` on exactly those datasets and
                 waits for it;
  3. mark_applied  stamps ``applied_at`` on the datasets whose confirmed paper
                 is now in the map, or that the resolver refuses for good (its
                 exclusion list). A dataset whose paper is still missing, say
                 because the archive's API failed, is left for the next run,
                 up to MAX_APPLY_ATTEMPTS runs. The stamp is the time ``select``
                 chose the datasets, so a call made while this run was mapping
                 is picked up by the next one;
  4. classify    when ``classify`` is on, runs ``paper_reuse_classification``
                 on the same datasets' new citations, up to
                 ``max_edges_per_run`` pairs.

DANDI only: the other archives' resolvers don't read the review table yet.
Paused at creation.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta
from typing import Any, Dict, List

from airflow import DAG
from airflow.exceptions import AirflowSkipException

try:
    from airflow.providers.standard.operators.python import PythonOperator
except Exception:  # pragma: no cover
    from airflow.operators.python import PythonOperator  # type: ignore

try:
    from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
except Exception:  # pragma: no cover
    from airflow.operators.trigger_dagrun import TriggerDagRunOperator  # type: ignore

try:
    from airflow.sdk import Param  # Airflow 3+
except Exception:  # pragma: no cover
    try:
        from airflow.models.param import Param  # Airflow 2.x
    except Exception:  # pragma: no cover
        Param = None  # type: ignore

from utils.database import get_db_connection
from utils.primary_paper_reviews import (
    MAX_APPLY_ATTEMPTS,
    count_apply_attempt,
    datasets_to_apply,
    ensure_review_tables,
    mark_applied,
    unmapped_confirmations,
)

logger = logging.getLogger(__name__)

DAG_ID = "primary_paper_apply"
SOURCE = "DANDI"
MAPPING_DAG_ID = "dandi_paper_mapping"
CLASSIFICATION_DAG_ID = "paper_reuse_classification"
SELECTED_XCOM = "{{ ti.xcom_pull(task_ids='select') }}"
CUTOFF_KEY = "selected_at"


def select(**context) -> List[str]:
    """The confirmed datasets to map (the mapping DAG's dataset_ids)."""
    with get_db_connection() as conn:
        with conn.cursor() as cursor:
            ensure_review_tables(cursor)
            # Taken before the datasets are read: a call made after this moment
            # is newer than the applied_at stamp and is applied by the next run.
            cursor.execute("SELECT clock_timestamp()")
            selected_at = cursor.fetchone()[0]
            todo = datasets_to_apply(cursor, SOURCE)
        conn.commit()
    context["ti"].xcom_push(key=CUTOFF_KEY, value=selected_at.isoformat())
    if not todo:
        raise AirflowSkipException("No confirmed primary papers waiting to be mapped")
    for row in todo:
        logger.info("%s %s: confirmed %s by %s", SOURCE, row["dataset_id"], ", ".join(row["dois"]),
                    ", ".join(row["reviewers"]) or "?")
    logger.info("Mapping %d %s datasets with newly confirmed primary papers", len(todo), SOURCE)
    return [row["dataset_id"] for row in todo]


def apply_done(**context) -> int:
    """Stamp what the mapping run settled; leave the rest for the next run."""
    ti = context["ti"]
    ids: List[str] = list(ti.xcom_pull(task_ids="select") or [])
    selected_at = ti.xcom_pull(task_ids="select", key=CUTOFF_KEY)
    run_id = context["run_id"]
    with get_db_connection() as conn:
        with conn.cursor() as cursor:
            missing = unmapped_confirmations(cursor, SOURCE, ids)
            gave_up = count_apply_attempt(cursor, SOURCE, sorted(missing))
            done = [ds for ds in ids if ds not in missing]
            n = mark_applied(cursor, SOURCE, done + gave_up, run_id, applied_at=selected_at)
        conn.commit()
    for ds, dois in sorted(missing.items()):
        if ds in gave_up:
            logger.error("%s %s: %s still not mapped after %d runs; giving up until a reviewer calls it again",
                         SOURCE, ds, ", ".join(dois), MAX_APPLY_ATTEMPTS)
        else:
            logger.warning("%s %s: %s is confirmed but was not mapped by this run; the next run tries again",
                           SOURCE, ds, ", ".join(dois))
    logger.info("Marked %d reviews applied (run %s): %d mapped or refused by the resolver, %d given up, %d left to retry",
                n, run_id, len(done), len(gave_up), len(missing) - len(gave_up))
    return n


def classify_wanted(**context) -> None:
    if not bool((context.get("params") or {}).get("classify", True)):
        raise AirflowSkipException("classify is off: run paper_reuse_classification yourself")


def _params() -> Dict[str, Any]:
    if Param is None:  # pragma: no cover
        return {"classify": True, "max_edges_per_run": 500}
    return {
        "classify": Param(True, type="boolean", title="Classify the new citations",
                          description="After mapping, run paper_reuse_classification on these datasets."),
        "max_edges_per_run": Param(500, type="integer", minimum=1, title="Max pairs to classify",
                                   description="Cap on citation pairs sent to the model in the classification run."),
    }


dag = DAG(
    DAG_ID,
    default_args={
        "owner": "neurod3",
        "depends_on_past": False,
        "start_date": datetime(2024, 1, 1),
        "email_on_failure": False,
        "email_on_retry": False,
    },
    description="Map datasets again after a reviewer confirms their primary paper, then classify the new citations",
    schedule="0 7 * * *",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["datasets", "papers", "review"],
    params=_params(),
    # conf values render as Python objects: dataset_ids as a list, the pair cap
    # as an int (the classification DAG's param is typed).
    render_template_as_native_obj=True,
)

select_task = PythonOperator(task_id="select", python_callable=select, dag=dag)

map_task = TriggerDagRunOperator(
    task_id="map",
    trigger_dag_id=MAPPING_DAG_ID,
    trigger_run_id="primary_paper_apply__{{ run_id }}__map",
    reset_dag_run=True,
    conf={"dataset_ids": SELECTED_XCOM},
    wait_for_completion=True,
    poke_interval=30,
    allowed_states=["success"],
    failed_states=["failed"],
    # A paused mapping DAG leaves the run queued; this timeout then fails the task.
    execution_timeout=timedelta(hours=6),
    dag=dag,
)

mark_task = PythonOperator(task_id="mark_applied", python_callable=apply_done, dag=dag)

classify_check = PythonOperator(task_id="classify_wanted", python_callable=classify_wanted, dag=dag)

classify_task = TriggerDagRunOperator(
    task_id="classify",
    trigger_dag_id=CLASSIFICATION_DAG_ID,
    trigger_run_id="primary_paper_apply__{{ run_id }}__classify",
    reset_dag_run=True,
    conf={
        "source_filter": SOURCE,
        "dataset_ids": SELECTED_XCOM,
        "max_edges_per_run": "{{ params.max_edges_per_run }}",
    },
    wait_for_completion=True,
    poke_interval=60,
    allowed_states=["success"],
    failed_states=["failed"],
    execution_timeout=timedelta(hours=12),
    dag=dag,
)

select_task >> map_task >> mark_task >> classify_check >> classify_task
