"""
Weekly primary-paper search.

For every real dataset whose archive metadata names no paper
(``dataset_status = 'no_paper'``), search for its primary paper and write a
review for a person to confirm. Nothing here changes a dataset's papers.

Per dataset (utils/primary_paper_search.py):
  1. candidates: papers naming the dataset ID (Europe PMC), an author + title
     search (OpenAlex), and the model's from-memory pick, kept only when its DOI
     checks out;
  2. each candidate looked up in OpenAlex (title, authors, year, venue, abstract);
  3. the model picks the primary paper among them, or none, with a 1-10
     confidence and a reason.

Results go to ``primary_paper_reviews`` / ``primary_paper_candidates``
(utils/primary_paper_reviews.py); every run writes a row to
``primary_paper_search_runs``. find_reuse's review calls and the resolver's
exclusion list are loaded first, so papers known to be wrong are never proposed.

Schedule: Sundays 06:00 UTC, paused at creation. ``archives`` defaults to
["DANDI"]; the other archives work the same way but are off until their search
has been checked.
"""

from __future__ import annotations

import logging
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

import requests
from airflow import DAG
from airflow.exceptions import AirflowFailException

try:
    from airflow.providers.standard.operators.python import PythonOperator
except Exception:  # pragma: no cover
    from airflow.operators.python import PythonOperator  # type: ignore

try:
    from airflow.sdk import Param  # Airflow 3+
except Exception:  # pragma: no cover
    try:
        from airflow.models.param import Param  # Airflow 2.x
    except Exception:  # pragma: no cover
        Param = None  # type: ignore

try:
    from airflow.models.xcom_arg import XComArg
except Exception:  # pragma: no cover
    XComArg = None  # type: ignore

from utils.classify_fulltext_reuse import VALID_REASONING_EFFORTS, openrouter_credit_remaining
from utils.database import get_db_connection
from utils.dataset_status import SOURCE_TABLES
from utils.find_reuse_core import Telemetry
from utils.llm_classify import get_openrouter_api_key, validate_openrouter_api_key
from utils.openalex_budget import check_openalex_budget
from utils.primary_paper_reviews import (
    STATUS_ERROR,
    ensure_review_tables,
    record_run,
    rejected_dois,
    save_proposal,
    seed_known_calls,
    select_datasets,
)
from utils.primary_paper_search import (
    DEFAULT_MODEL,
    DEFAULT_REASONING_EFFORT,
    PROMPT_VERSION,
    author_names,
    contributor_names,
    dataset_year,
    propose_for_dataset,
)
from utils.targeting import requested_dataset_ids

logger = logging.getLogger(__name__)

DAG_ID = "primary_paper_search"
POOL_NAME = "paper_reuse_classification_pool"
DEFAULT_ARCHIVES = ["DANDI"]
ARCHIVE_CHOICES = list(SOURCE_TABLES)


def _params(context) -> Dict[str, Any]:
    return dict(context.get("params") or {})


def _archives(params: Dict[str, Any]) -> List[str]:
    raw = params.get("archives") or DEFAULT_ARCHIVES
    if isinstance(raw, str):
        raw = [a for a in raw.replace(",", " ").split() if a]
    by_lower = {a.lower(): a for a in ARCHIVE_CHOICES}
    out, unknown = [], []
    for a in raw:
        name = by_lower.get(str(a).strip().lower())
        (out if name else unknown).append(name or a)
    if unknown:
        raise AirflowFailException(f"Unknown archives {unknown}; choose from {ARCHIVE_CHOICES}")
    return list(dict.fromkeys(out))


def _model(params: Dict[str, Any]) -> str:
    return (str(params.get("model") or "").strip()) or DEFAULT_MODEL


def _reasoning_effort(params: Dict[str, Any]) -> Optional[str]:
    raw = str(params.get("reasoning_effort") or DEFAULT_REASONING_EFFORT).strip().lower()
    if raw in ("", "none"):
        return None
    if raw not in VALID_REASONING_EFFORTS:
        raise AirflowFailException(f"reasoning_effort={raw!r} is not one of {sorted(VALID_REASONING_EFFORTS)} or 'none'")
    return raw


def _run_id(context) -> str:
    dag_run = context.get("dag_run")
    return getattr(dag_run, "run_id", None) or context.get("run_id") or "manual"


# --------------------------------------------------------------------------- #
# Tasks
# --------------------------------------------------------------------------- #

def prepare(**context) -> Dict[str, Any]:
    """Create the tables, load find_reuse's review once, check keys and budgets."""
    params = _params(context)
    with get_db_connection() as conn:
        cur = conn.cursor()
        ddl = ensure_review_tables(cur)
        seeded = seed_known_calls(cur)
        conn.commit()
    logger.info("Review tables ready (%s); known review calls added: %s", ddl, seeded)

    if not params.get("dry_run"):
        key = get_openrouter_api_key()
        validate_openrouter_api_key(key)
        remaining = openrouter_credit_remaining(_model(params))
        floor = float(params.get("min_credit_usd") or 0)
        if remaining is not None:
            logger.info("OpenRouter credit remaining: $%.2f (floor $%.2f)", remaining, floor)
            if remaining < floor:
                raise AirflowFailException(f"OpenRouter credit ${remaining:.2f} is below min_credit_usd=${floor:.2f}")
    check_openalex_budget(params)
    return {"seeded": seeded, "started_at": datetime.now(timezone.utc).isoformat()}


def select_and_batch(**context) -> List[Dict[str, Any]]:
    """Pick the datasets to search and split them into batches for the mapped task."""
    params = _params(context)
    archives = _archives(params)
    ids = requested_dataset_ids(params)
    limit = int(params.get("max_datasets_per_run") or 0) or None
    batch_size = max(1, int(params.get("batch_size") or 10))
    rerun = bool(params.get("rerun_existing"))
    picked: List[Dict[str, Any]] = []
    with get_db_connection() as conn:
        cur = conn.cursor()
        for source in archives:
            left = None if limit is None else limit - len(picked)
            if left is not None and left <= 0:
                break
            rows = select_datasets(cur, source, prompt_version=PROMPT_VERSION, dataset_ids=ids,
                                   rerun_existing=rerun, limit=left)
            logger.info("%s: %d datasets to search", source, len(rows))
            picked.extend({"source": source, "dataset_id": r["dataset_id"]} for r in rows)
    if ids and not picked:
        logger.warning("None of dataset_ids %s needs a search (not no_paper, confirmed, or already searched)", ids)
    batches = [picked[i:i + batch_size] for i in range(0, len(picked), batch_size)]
    logger.info("%d datasets in %d batches of up to %d", len(picked), len(batches), batch_size)
    return [{"batch": b, "batch_index": i} for i, b in enumerate(batches)]


def _load_context(cur, source: str, dataset_id: str) -> Optional[Dict[str, Any]]:
    rows = select_datasets(cur, source, prompt_version=PROMPT_VERSION, dataset_ids=[dataset_id], rerun_existing=True)
    if not rows:
        return None
    r = rows[0]
    contributors = r.get("contributors") or r.get("authors") or []
    return {
        "source": source,
        "dataset_id": dataset_id,
        "title": r.get("title"),
        "description": r.get("description"),
        "contributors": contributor_names(contributors),
        "authors": author_names(contributors),
        "created": dataset_year(r.get("created_at")),
        "updated_at": r.get("updated_at"),
    }


def search_batch(*, batch: List[Dict[str, Any]], batch_index: int, **context) -> Dict[str, Any]:
    """Search each dataset in the batch (a few at a time) and save its review."""
    params = _params(context)
    model = _model(params)
    effort = _reasoning_effort(params)
    dry_run = bool(params.get("dry_run"))
    workers = max(1, int(params.get("workers") or 4))
    run_id = _run_id(context)
    started = time.monotonic()

    with get_db_connection() as conn:
        cur = conn.cursor()
        jobs = []
        for item in batch:
            ctx = _load_context(cur, item["source"], item["dataset_id"])
            if ctx is None:
                logger.info("%s %s: no longer needs a search, skipped", item["source"], item["dataset_id"])
                continue
            jobs.append((ctx, rejected_dois(cur, item["source"], item["dataset_id"])))

    telemetries: List[Telemetry] = []

    def run_one(job):
        ctx, excluded = job
        tel = Telemetry()
        telemetries.append(tel)
        with requests.Session() as session:
            try:
                return ctx, propose_for_dataset(session, ctx, telemetry=tel, model=model, reasoning_effort=effort,
                                                exclude_dois=excluded)
            except Exception as exc:  # one dataset's failure must not lose the batch
                logger.exception("%s %s: search failed", ctx["source"], ctx["dataset_id"])
                return ctx, {"status": STATUS_ERROR, "candidates": [], "error": f"{type(exc).__name__}: {exc}",
                             "error_kind": "exception", "fatal": False, "cost_usd": 0.0}

    stats = Counter()
    cost = 0.0
    fatal_error = None
    with ThreadPoolExecutor(max_workers=workers) as pool:
        results = list(pool.map(run_one, jobs))
    with get_db_connection() as conn:
        cur = conn.cursor()
        for ctx, result in results:
            stats[result["status"]] += 1
            cost += float(result.get("cost_usd") or 0)
            choice = next((c for c in result["candidates"] if c.get("is_llm_choice")), None)
            logger.info(
                "%s %s: %s%s (confidence %s, %d candidates, $%.4f)%s",
                ctx["source"], ctx["dataset_id"], result["status"],
                f" -> {choice['doi']} [{','.join(choice['found_by'])}]" if choice else "",
                result.get("confidence"), len(result["candidates"]), float(result.get("cost_usd") or 0),
                f" error={result.get('error')}" if result.get("error") else "",
            )
            if result.get("fatal"):
                fatal_error = result.get("error")
            if not dry_run:
                save_proposal(cur, ctx["source"], ctx["dataset_id"], result, model=model, reasoning_effort=effort,
                              prompt_version=PROMPT_VERSION, dataset_updated_at=ctx.get("updated_at"),
                              run_id=run_id)
        conn.commit()

    telemetry = Counter()
    for tel in telemetries:
        telemetry.update({k: v for k, v in tel.to_dict().items() if isinstance(v, (int, float))})
    summary = {"batch_index": batch_index, "datasets": len(results), "by_status": dict(stats),
               "cost_usd": round(cost, 6), "seconds": round(time.monotonic() - started, 1),
               "telemetry": dict(telemetry)}
    logger.info("Batch %d done: %s", batch_index, summary)
    if fatal_error:
        raise AirflowFailException(f"Fatal API error in batch {batch_index}: {fatal_error}")
    return summary


def summarize(**context) -> Dict[str, Any]:
    params = _params(context)
    ti = context["ti"]
    prep = ti.xcom_pull(task_ids="prepare") or {}
    raw = ti.xcom_pull(task_ids="search_batch") or []
    if isinstance(raw, dict):
        raw = [raw]
    results = [r for r in raw if isinstance(r, dict)]
    by_status, telemetry = Counter(), Counter()
    cost = 0.0
    for r in results:
        by_status.update(r.get("by_status") or {})
        telemetry.update(r.get("telemetry") or {})
        cost += float(r.get("cost_usd") or 0)
    planned = ti.xcom_pull(task_ids="select_and_batch") or []
    failed = [str(b.get("batch_index")) for b in planned
              if b.get("batch_index") not in {r.get("batch_index") for r in results}]
    run = {
        "run_id": _run_id(context),
        "started_at": prep.get("started_at"),
        "archives": _archives(params),
        "model": _model(params),
        "prompt_version": PROMPT_VERSION,
        "datasets": sum(by_status.values()),
        "by_status": dict(by_status),
        "cost_usd": round(cost, 6),
        "telemetry": dict(telemetry),
        "failed_batches": failed,
    }
    logger.info("Primary-paper search run: %s", run)
    if not params.get("dry_run"):
        with get_db_connection() as conn:
            cur = conn.cursor()
            record_run(cur, run)
            conn.commit()
    if failed:
        raise AirflowFailException(f"{len(failed)} batch(es) failed: {failed}; their datasets are retried next run")
    return run


# --------------------------------------------------------------------------- #
# DAG
# --------------------------------------------------------------------------- #

def _build_params() -> Dict[str, Any]:
    p: Dict[str, Any] = {
        "archives": DEFAULT_ARCHIVES,
        "model": DEFAULT_MODEL,
        "reasoning_effort": DEFAULT_REASONING_EFFORT,
        "dataset_ids": [],
        "max_datasets_per_run": 0,
        "batch_size": 10,
        "workers": 4,
        "rerun_existing": False,
        "dry_run": False,
        "min_credit_usd": 2.0,
        "min_openalex_requests": 500,
    }
    if Param is None:  # pragma: no cover
        return p
    p.update({
        "archives": Param(DEFAULT_ARCHIVES, type="array", title="Archives",
                          description=f"Which archives to search. Default DANDI only. Any of {ARCHIVE_CHOICES}."),
        "model": Param(DEFAULT_MODEL, type="string", title="Model", description="OpenRouter model slug."),
        "reasoning_effort": Param(DEFAULT_REASONING_EFFORT, type="string", title="Reasoning effort",
                                  enum=sorted(VALID_REASONING_EFFORTS) + ["none"]),
        "dataset_ids": Param([], type="array", title="Dataset IDs",
                             description="Search only these (they must still have no paper). Empty = all due."),
        "max_datasets_per_run": Param(0, type="integer", title="Max datasets per run", description="0 = no limit."),
        "batch_size": Param(10, type="integer", title="Datasets per batch"),
        "workers": Param(4, type="integer", title="Datasets searched at once in a batch"),
        "rerun_existing": Param(False, type="boolean", title="Search again",
                                description="Search already-searched datasets again (never confirmed ones)."),
        "dry_run": Param(False, type="boolean", title="Dry run",
                         description="Search and log, but write no reviews."),
        "min_credit_usd": Param(2.0, type="number", title="Minimum OpenRouter credit"),
        "min_openalex_requests": Param(500, type="integer", title="Minimum OpenAlex requests left today"),
    })
    return p


dag = DAG(
    DAG_ID,
    default_args={
        "owner": "neurod3",
        "depends_on_past": False,
        "start_date": datetime(2024, 1, 1),
        "email_on_failure": False,
        "email_on_retry": False,
    },
    description="Weekly search for primary papers of datasets with none; writes reviews for a person to confirm",
    schedule="0 6 * * 0",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["datasets", "papers", "llm", "review"],
    params=_build_params(),
)

prepare_task = PythonOperator(task_id="prepare", python_callable=prepare, dag=dag)
select_task = PythonOperator(task_id="select_and_batch", python_callable=select_and_batch, dag=dag)

if XComArg is None:  # pragma: no cover
    raise RuntimeError("Dynamic task mapping requires XComArg (airflow.models.xcom_arg).")

search_task = PythonOperator.partial(
    task_id="search_batch",
    python_callable=search_batch,
    pool=POOL_NAME,
    dag=dag,
).expand(op_kwargs=XComArg(select_task))

summarize_task = PythonOperator(
    task_id="summarize",
    python_callable=summarize,
    trigger_rule="all_done",
    dag=dag,
)

prepare_task >> select_task >> search_task >> summarize_task
