"""
Primary-paper benchmark DAG (``primary_paper_benchmark``).

How well does the AI search for a dataset's primary paper do against the
manual review? It runs the real search (utils/primary_paper_search.py) on the
163 DANDI datasets a person reviewed, hides the reviewers' calls from it, and
scores each dataset's pick: a confusion matrix, precision, recall and F1
(evals/primary_paper/scoring.py).

``models`` takes several OpenRouter model slugs. Every model chooses among the
same search results, so the scores compare the models and nothing else.

A pick no reviewer has judged is ``needs_review``: it is left out of precision
until a person judges it, and the run reports the range precision can end in.

Manual trigger only; each run costs money (about $0.40 per model with the
pipeline's own model). Results go to ``eval_runs`` / ``eval_results``
(evals/store.py). The review tables and the dataset pages are never written.

    prepare ─▶ run_benchmark
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Any, Dict, List, Optional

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

from utils.classify_fulltext_reuse import VALID_REASONING_EFFORTS, openrouter_credit_remaining
from utils.llm_classify import get_openrouter_api_key, validate_openrouter_api_key
from utils.openalex_budget import check_openalex_budget
from utils.primary_paper_search import DEFAULT_MODEL, DEFAULT_REASONING_EFFORT

from evals import store
from evals.primary_paper import answer_key, runner

logger = logging.getLogger(__name__)

DAG_ID = "primary_paper_benchmark"
POOL_NAME = "paper_reuse_classification_pool"


def _params(context) -> Dict[str, Any]:
    return dict(context.get("params") or {})


def models_from(params: Dict[str, Any]) -> List[str]:
    raw = params.get("models") or [DEFAULT_MODEL]
    if isinstance(raw, str):
        raw = raw.replace(",", " ").split()
    try:
        return runner.clean_models([str(m) for m in raw])
    except ValueError as exc:
        raise AirflowFailException(str(exc))


def reasoning_effort_from(params: Dict[str, Any]) -> Optional[str]:
    raw = str(params.get("reasoning_effort") or DEFAULT_REASONING_EFFORT).strip().lower()
    if raw in ("", "none"):
        return None
    if raw not in VALID_REASONING_EFFORTS:
        raise AirflowFailException(f"reasoning_effort={raw!r} is not one of {sorted(VALID_REASONING_EFFORTS)} or 'none'")
    return raw


def dataset_ids_from(params: Dict[str, Any]) -> Optional[List[str]]:
    raw = params.get("dataset_ids") or []
    if isinstance(raw, str):
        raw = raw.replace(",", " ").split()
    ids = [str(d).strip() for d in raw if str(d).strip()]
    return ids or None


def prepare(**context) -> Dict[str, Any]:
    """Check the settings, the key, the credit and today's OpenAlex budget before anything is spent."""
    params = _params(context)
    models = models_from(params)
    reasoning_effort_from(params)
    try:
        datasets = answer_key.target_datasets(int(params.get("max_datasets") or 0) or None, dataset_ids_from(params))
    except ValueError as exc:
        raise AirflowFailException(str(exc))
    validate_openrouter_api_key(get_openrouter_api_key())
    floor = float(params.get("min_credit_usd") or 0)
    remaining = openrouter_credit_remaining(models[0])
    if remaining is not None:
        logger.info("OpenRouter credit remaining: $%.2f (floor $%.2f)", remaining, floor)
        if remaining < floor:
            raise AirflowFailException(f"OpenRouter credit ${remaining:.2f} is below min_credit_usd=${floor:.2f}")
    check_openalex_budget(params)
    logger.info("Benchmark: %d datasets, models %s", len(datasets), models)
    return {"models": models, "datasets": len(datasets)}


def run_benchmark(**context) -> Dict[str, Any]:
    params = _params(context)
    dag_run = context.get("dag_run")
    report = runner.run(
        models_from(params),
        limit=int(params.get("max_datasets") or 0) or None,
        dataset_ids=dataset_ids_from(params),
        workers=max(1, int(params.get("workers") or 8)),
        reasoning_effort=reasoning_effort_from(params),
        run_group=getattr(dag_run, "run_id", None) or context.get("run_id") or "manual",
        started_by=f"Airflow {DAG_ID}",
        use_review_tab=bool(params.get("use_review_tab", True)),
        log=logger.info,
    )
    summary = [{k: r[k] for k in ("run_id", "model", "status", "cost_usd", "seconds", "error")}
               | {m: r["metrics"][m] for m in ("precision", "precision_min", "precision_max", "recall", "f1",
                                                "tp", "fp", "fn", "tn", "needs_review", "errors")}
               for r in report["runs"]]
    failed = [r["model"] for r in report["runs"] if r["status"] == store.STATUS_FAILED]
    if failed:
        raise AirflowFailException(f"Did not finish for {failed}: "
                                   + "; ".join(str(r["error"]) for r in report["runs"] if r["error"]))
    return {"run_group": report["run_group"], "runs": summary}


def _build_params() -> Dict[str, Any]:
    p: Dict[str, Any] = {
        "models": [DEFAULT_MODEL],
        "reasoning_effort": DEFAULT_REASONING_EFFORT,
        "max_datasets": 0,
        "dataset_ids": [],
        "workers": 8,
        "use_review_tab": True,
        "min_credit_usd": 2.0,
        "min_openalex_requests": 500,
    }
    if Param is None:  # pragma: no cover
        return p
    p.update({
        "models": Param([DEFAULT_MODEL], type="array", title="Models",
                        description="OpenRouter model slugs (vendor/model). One run, and one score, per model; "
                                    "all models choose among the same search results."),
        "reasoning_effort": Param(DEFAULT_REASONING_EFFORT, type="string", title="Reasoning effort",
                                  enum=sorted(VALID_REASONING_EFFORTS) + ["none"]),
        "max_datasets": Param(0, type="integer", title="Max datasets",
                              description="0 = all 163 datasets of the manual review. A small number is a quick look."),
        "dataset_ids": Param([], type="array", title="Dataset IDs",
                             description="Only these datasets (they must be in the manual review). Empty = all."),
        "workers": Param(8, type="integer", title="Datasets searched at once"),
        "use_review_tab": Param(True, type="boolean", title="Count the review tab's calls",
                                description="Also score against calls reviewers made in the site's review tab. "
                                            "Off = the review file and benchmark judgments only."),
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
        "retries": 0,
    },
    description="Benchmark: the AI primary-paper search scored against the manual review, per model",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["neurod3", "evals", "llm"],
    params=_build_params(),
)

prepare_task = PythonOperator(task_id="prepare", python_callable=prepare, dag=dag)
run_task = PythonOperator(task_id="run_benchmark", python_callable=run_benchmark, pool=POOL_NAME, dag=dag)

prepare_task >> run_task
