"""
Tables every benchmark shares, so a new one needs no tables of its own and
shows up beside the others.

``eval_runs``       one row per benchmark run of one model
``eval_results``    one row per item (a dataset, a paper-dataset pair, ...) in a run
``eval_judgments``  a person's call on an answer the answer key did not cover.
                    Judgments belong to the benchmark, not to a run: every run
                    that gave the same answer is scored by the same judgment.

``benchmark`` names the benchmark (evals/<benchmark>/). ``item_id`` and
``answer`` are text the benchmark defines; ``detail`` and ``metrics`` are its
own JSON. Nothing here touches the tables the site reads.

(The reuse-classification benchmark predates these tables and keeps its own,
reuse_benchmark_runs / reuse_benchmark_results.)
"""

from __future__ import annotations

import json
from typing import Any, Dict, List, Optional, Sequence

from psycopg2.extras import Json

RUNS_TABLE = "eval_runs"
RESULTS_TABLE = "eval_results"
JUDGMENTS_TABLE = "eval_judgments"

STATUS_RUNNING = "running"
STATUS_FINISHED = "finished"
STATUS_FAILED = "failed"

DDL = f"""
CREATE TABLE IF NOT EXISTS {RUNS_TABLE} (
    id BIGSERIAL PRIMARY KEY,
    benchmark TEXT NOT NULL,
    run_group TEXT NOT NULL,
    model TEXT,
    reasoning_effort TEXT,
    prompt_version INTEGER,
    status TEXT NOT NULL DEFAULT '{STATUS_RUNNING}',
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ,
    started_by TEXT,
    items INTEGER,
    cost_usd NUMERIC(12, 6),
    seconds INTEGER,
    params JSONB,
    metrics JSONB,
    error TEXT
);
CREATE INDEX IF NOT EXISTS idx_eval_runs_benchmark ON {RUNS_TABLE} (benchmark, started_at DESC);

CREATE TABLE IF NOT EXISTS {RESULTS_TABLE} (
    id BIGSERIAL PRIMARY KEY,
    run_id BIGINT NOT NULL REFERENCES {RUNS_TABLE} (id) ON DELETE CASCADE,
    item_id TEXT NOT NULL,
    answer TEXT,
    outcome TEXT,
    detail JSONB,
    cost_usd NUMERIC(12, 6),
    error TEXT,
    UNIQUE (run_id, item_id)
);
CREATE INDEX IF NOT EXISTS idx_eval_results_run ON {RESULTS_TABLE} (run_id);

CREATE TABLE IF NOT EXISTS {JUDGMENTS_TABLE} (
    id BIGSERIAL PRIMARY KEY,
    benchmark TEXT NOT NULL,
    item_id TEXT NOT NULL,
    answer TEXT NOT NULL,
    call TEXT NOT NULL,
    note TEXT,
    judged_by TEXT NOT NULL,
    judged_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (benchmark, item_id, answer)
);
"""


def _json(value: Any) -> Json:
    return Json(value, dumps=lambda o: json.dumps(o, default=str))


def ensure_tables(cursor) -> None:
    cursor.execute(DDL)


def start_run(cursor, benchmark: str, run_group: str, *, model: Optional[str], reasoning_effort: Optional[str],
              prompt_version: Optional[int], params: Dict[str, Any], started_by: Optional[str]) -> int:
    cursor.execute(
        f"""
        INSERT INTO {RUNS_TABLE} (benchmark, run_group, model, reasoning_effort, prompt_version, params, started_by)
        VALUES (%s, %s, %s, %s, %s, %s, %s) RETURNING id
        """,
        (benchmark, run_group, model, reasoning_effort, prompt_version, _json(params), started_by),
    )
    return int(cursor.fetchone()[0])


def save_result(cursor, run_id: int, item_id: str, *, answer: Optional[str], outcome: Optional[str],
                detail: Dict[str, Any], cost_usd: float = 0.0, error: Optional[str] = None) -> None:
    """Insert an item's result, or replace it when the run already has one for the item."""
    cursor.execute(
        f"""
        INSERT INTO {RESULTS_TABLE} (run_id, item_id, answer, outcome, detail, cost_usd, error)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (run_id, item_id) DO UPDATE SET
            answer = EXCLUDED.answer, outcome = EXCLUDED.outcome, detail = EXCLUDED.detail,
            cost_usd = EXCLUDED.cost_usd, error = EXCLUDED.error
        """,
        (run_id, item_id, answer, outcome, _json(detail), cost_usd, error),
    )


def finish_run(cursor, run_id: int, *, status: str, metrics: Optional[Dict[str, Any]], items: int,
               cost_usd: float, seconds: Optional[int], error: Optional[str] = None) -> None:
    cursor.execute(
        f"""
        UPDATE {RUNS_TABLE}
           SET status = %s, metrics = %s, items = %s, cost_usd = %s, seconds = %s, error = %s, finished_at = NOW()
         WHERE id = %s
        """,
        (status, _json(metrics) if metrics is not None else None, items, cost_usd, seconds, error, run_id),
    )


def set_outcomes(cursor, run_id: int, scored: Dict[str, Dict[str, Any]], metrics: Dict[str, Any]) -> None:
    """
    Re-score a stored run. ``scored``: {item_id: {"outcome": ..., "detail": {...}}};
    the detail keys given are merged into the stored detail (they are the parts
    that depend on the answer key). The answers themselves are not touched.
    """
    for item_id, s in scored.items():
        cursor.execute(
            f"""
            UPDATE {RESULTS_TABLE} SET outcome = %s, detail = COALESCE(detail, '{{}}'::jsonb) || %s
             WHERE run_id = %s AND item_id = %s
            """,
            (s["outcome"], _json(s.get("detail") or {}), run_id, item_id),
        )
    cursor.execute(f"UPDATE {RUNS_TABLE} SET metrics = %s WHERE id = %s", (_json(metrics), run_id))


def runs(cursor, benchmark: str, *, status: Optional[str] = None) -> List[Dict[str, Any]]:
    cursor.execute(
        f"""
        SELECT id, run_group, model, reasoning_effort, prompt_version, status, started_at, finished_at,
               items, cost_usd, seconds, metrics, error, params, started_by
          FROM {RUNS_TABLE}
         WHERE benchmark = %s AND (%s::text IS NULL OR status = %s)
         ORDER BY started_at DESC, id DESC
        """,
        (benchmark, status, status),
    )
    cols = ["id", "run_group", "model", "reasoning_effort", "prompt_version", "status", "started_at",
            "finished_at", "items", "cost_usd", "seconds", "metrics", "error", "params", "started_by"]
    return [dict(zip(cols, row)) for row in cursor.fetchall()]


def results(cursor, run_id: int) -> List[Dict[str, Any]]:
    cursor.execute(
        f"SELECT item_id, answer, outcome, detail, cost_usd, error FROM {RESULTS_TABLE} WHERE run_id = %s ORDER BY item_id",
        (run_id,),
    )
    cols = ["item_id", "answer", "outcome", "detail", "cost_usd", "error"]
    return [dict(zip(cols, row)) for row in cursor.fetchall()]


def judgments(cursor, benchmark: str, item_ids: Optional[Sequence[str]] = None) -> List[Dict[str, Any]]:
    cursor.execute(
        f"""
        SELECT item_id, answer, call, note, judged_by, judged_at
          FROM {JUDGMENTS_TABLE}
         WHERE benchmark = %s AND (%s::text[] IS NULL OR item_id = ANY(%s))
         ORDER BY judged_at
        """,
        (benchmark, list(item_ids) if item_ids is not None else None, list(item_ids) if item_ids is not None else None),
    )
    cols = ["item_id", "answer", "call", "note", "judged_by", "judged_at"]
    return [dict(zip(cols, row)) for row in cursor.fetchall()]


def save_judgment(cursor, benchmark: str, item_id: str, answer: str, call: str, judged_by: str,
                  note: Optional[str] = None) -> None:
    """Record a person's call on an answer; a later call on the same answer replaces the earlier one."""
    cursor.execute(
        f"""
        INSERT INTO {JUDGMENTS_TABLE} (benchmark, item_id, answer, call, note, judged_by)
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (benchmark, item_id, answer) DO UPDATE SET
            call = EXCLUDED.call, note = EXCLUDED.note, judged_by = EXCLUDED.judged_by, judged_at = NOW()
        """,
        (benchmark, item_id, answer, call, note, judged_by),
    )
