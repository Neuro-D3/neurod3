"""
Reviewer-only, read-only endpoints for the Benchmarks tab.

A benchmark scores a part of the pipeline against answers a person gave
(airflow/dags/evals/). Runs are started from Airflow or the command line,
never from here: each one costs money.

``primary_paper``         the AI primary-paper search against the manual review.
                          Runs in ``eval_runs``, one row per dataset in
                          ``eval_results`` (airflow/dags/evals/store.py owns the
                          schema; the scores are in the run's ``metrics`` JSON).
``reuse_classification``  the reuse classifier against reviewed paper-dataset
                          pairs. It predates the shared tables and keeps its
                          own, ``reuse_benchmark_runs``; listed here as it is.

Every endpoint needs an allowlisted GitHub sign-in (auth.require_reviewer).
"""

from __future__ import annotations

import logging
from typing import Any, Callable, Dict, List, Optional

from fastapi import APIRouter, Depends, HTTPException
from psycopg.rows import dict_row

from auth import Reviewer, require_reviewer

logger = logging.getLogger(__name__)

EVAL_RUNS_TABLE = "eval_runs"
EVAL_RESULTS_TABLE = "eval_results"
REUSE_RUNS_TABLE = "reuse_benchmark_runs"

PRIMARY_PAPER = "primary_paper"
REUSE_CLASSIFICATION = "reuse_classification"

# What the tab says about each benchmark. ``kind`` picks the page's layout.
BENCHMARKS: List[Dict[str, str]] = [
    {
        "key": PRIMARY_PAPER,
        "kind": "confusion_matrix",
        "title": "Primary-paper search",
        "description": "The AI search for a dataset's primary paper, scored against the manual review of 163 "
                       "DANDI datasets. The reviewers' calls are hidden from the search.",
        "started_with": "primary_paper_benchmark",
    },
    {
        "key": REUSE_CLASSIFICATION,
        "kind": "reuse_classification",
        "title": "Reuse classification",
        "description": "The reuse classifier, scored against paper-dataset pairs that reviewers judged by hand.",
        "started_with": "reuse_classification_benchmark_test",
    },
]

# Set by main.py: a context manager that yields a psycopg connection.
connect: Optional[Callable[[], Any]] = None

router = APIRouter(prefix="/api/benchmarks", tags=["benchmarks"])


def _conn():
    if connect is None:  # pragma: no cover - wired in main.py
        raise HTTPException(status_code=500, detail="Database is not configured")
    return connect()


def _exists(cursor, table: str) -> bool:
    cursor.execute("SELECT to_regclass(%s) IS NOT NULL AS ok", (f"public.{table}",))
    row = cursor.fetchone()
    return bool(row and row["ok"])


def _jsonable(row: Dict[str, Any]) -> Dict[str, Any]:
    out = {}
    for k, v in row.items():
        if hasattr(v, "isoformat"):
            v = v.isoformat()
        elif v.__class__.__name__ == "Decimal":
            v = float(v)
        out[k] = v
    return out


RUN_COLUMNS = ("id, run_group, model, reasoning_effort, prompt_version, status, started_at, finished_at, "
               "started_by, items, cost_usd, seconds, metrics, error")


def _eval_runs(cursor, benchmark: str) -> List[Dict[str, Any]]:
    cursor.execute(
        f"SELECT {RUN_COLUMNS} FROM {EVAL_RUNS_TABLE} WHERE benchmark = %s ORDER BY started_at DESC, id DESC",
        (benchmark,),
    )
    return [_jsonable(r) for r in cursor.fetchall()]


def _reuse_runs(cursor) -> List[Dict[str, Any]]:
    cursor.execute(
        f"""
        SELECT id, run_id, started_at, finished_at, pair_set, model, reasoning_effort, prompt_version,
               dry_run, passed, failures, thresholds, metrics, usage
          FROM {REUSE_RUNS_TABLE}
         ORDER BY started_at DESC NULLS LAST, id DESC
        """
    )
    runs = []
    for r in cursor.fetchall():
        r = _jsonable(r)
        metrics = dict(r.get("metrics") or {})
        # Every disagreement with the model's reasoning: long, and not shown in the list.
        metrics.pop("disagreements", None)
        r["metrics"] = metrics
        # The reuse benchmark records tokens, not dollars.
        usage = r.pop("usage", None)
        r["total_tokens"] = usage.get("total_tokens") if isinstance(usage, dict) else None
        runs.append(r)
    return runs


@router.get("")
def list_benchmarks(reviewer: Reviewer = Depends(require_reviewer)) -> Dict[str, Any]:
    """Every benchmark with its runs, newest first. A benchmark that has never run has no runs."""
    out = []
    with _conn() as conn, conn.cursor(row_factory=dict_row) as cursor:
        for meta in BENCHMARKS:
            if meta["key"] == REUSE_CLASSIFICATION:
                runs = _reuse_runs(cursor) if _exists(cursor, REUSE_RUNS_TABLE) else []
            else:
                runs = _eval_runs(cursor, meta["key"]) if _exists(cursor, EVAL_RUNS_TABLE) else []
            out.append({**meta, "runs": runs})
    return {"benchmarks": out}


@router.get("/primary_paper/runs/{run_id}")
def primary_paper_run(run_id: int, reviewer: Reviewer = Depends(require_reviewer)) -> Dict[str, Any]:
    """One run of the primary-paper benchmark with every dataset's result."""
    with _conn() as conn, conn.cursor(row_factory=dict_row) as cursor:
        if not (_exists(cursor, EVAL_RUNS_TABLE) and _exists(cursor, EVAL_RESULTS_TABLE)):
            raise HTTPException(status_code=404, detail="No benchmark runs yet")
        cursor.execute(
            f"SELECT {RUN_COLUMNS} FROM {EVAL_RUNS_TABLE} WHERE benchmark = %s AND id = %s",
            (PRIMARY_PAPER, run_id),
        )
        run = cursor.fetchone()
        if not run:
            raise HTTPException(status_code=404, detail=f"No primary-paper benchmark run {run_id}")
        cursor.execute(
            f"""
            SELECT item_id, answer, outcome, detail, cost_usd, error
              FROM {EVAL_RESULTS_TABLE} WHERE run_id = %s ORDER BY item_id
            """,
            (run_id,),
        )
        results = []
        for r in cursor.fetchall():
            r = _jsonable(r)
            detail = r.pop("detail", None) or {}
            # The stored detail first, so the row's own columns win over a key of the same name.
            results.append({**detail, **r})
    return {"run": _jsonable(run), "results": results}
