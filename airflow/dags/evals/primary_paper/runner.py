"""
Run the primary-paper benchmark: the real search (utils/primary_paper_search)
on the datasets of the manual review, for one or more models, scored against
the reviewers' calls.

    cd /opt/airflow/dags
    python -m evals.primary_paper                                  # the pipeline's own model
    python -m evals.primary_paper --models vendor/a,vendor/b       # compare models
    python -m evals.primary_paper --limit 10 --no-write            # a quick look, nothing stored
    python -m evals.primary_paper --rescore                        # score stored runs again, no AI calls

The search runs blind: the reviewers' calls are not shown to it and nothing is
excluded, because those calls are what it is scored against. The two searches
that do not involve a model (papers naming the dataset ID, author + title) run
once per dataset and every model chooses among the same results, so a
difference between models is the model's.

It writes only to the eval tables (evals/store.py): one ``eval_runs`` row per
model and one ``eval_results`` row per dataset. The review tables and the
dataset pages are never written. Reads: ``dandi_dataset`` (title, description,
contributors) and the answer key (answer_key.py).
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

import requests

from utils.classify_fulltext_reuse import uses_openrouter
from utils.database import get_db_connection
from utils.find_reuse_core import ApiQuotaExhausted, Telemetry
from utils.primary_paper_search import (
    DEFAULT_MODEL,
    DEFAULT_REASONING_EFFORT,
    PROMPT_VERSION,
    author_names,
    contributor_names,
    dataset_year,
    propose_for_dataset,
    search_candidates,
)

from evals import store
from evals.primary_paper import BENCHMARK, answer_key, scoring

logger = logging.getLogger(__name__)

STATUS_ERROR = "error"
ERROR_KIND_QUOTA = "quota_exhausted"    # as utils.primary_paper_search names a spent lookup quota
FLUSH_EVERY = 10
CANDIDATE_KEYS = ("doi", "title", "year", "found_by", "llm_verdict", "is_llm_choice")

STAGE_SEARCH = "search_never_found"     # the reviewers' paper was not among the candidates
STAGE_CHOICE = "found_not_picked"       # it was among them, and the model did not pick it


# --------------------------------------------------------------------------- #
# Scoring stored results (also used to score a run again later)
# --------------------------------------------------------------------------- #

def score_results(rows: Sequence[Mapping[str, Any]], calls: Mapping[str, Mapping[str, str]],
                  ) -> Tuple[Dict[str, Dict[str, Any]], Dict[str, Any]]:
    """
    Score result rows ({item_id, answer, detail}) against ``calls``.

    Returns (scored, metrics). ``scored``: {item_id: {"outcome", "detail"}},
    where detail holds what depends on the answer key: the row, the reviewers'
    calls, which of their primary papers the search found, and for a dataset
    whose confirmed paper was not picked, the stage that lost it.
    """
    scored: Dict[str, Dict[str, Any]] = {}
    pairs: List[Tuple[str, str]] = []
    stages, by_status = Counter(), Counter()
    pick_found_by: Dict[str, Counter] = {}
    for r in rows:
        detail = r.get("detail") or {}
        ds_calls = dict(calls.get(answer_key.dataset_of(r["item_id"]), {}))
        row, outcome = scoring.score_pick(ds_calls, r.get("answer"), failed=detail.get("status") == STATUS_ERROR)
        pairs.append((row, outcome))
        by_status[detail.get("status") or "unknown"] += 1
        candidates = detail.get("candidates") or []
        found = {str(c.get("doi") or "").lower() for c in candidates}
        primaries = sorted(d for d, c in ds_calls.items() if c == scoring.CALL_PRIMARY)
        primaries_found = [d for d in primaries if d in found]
        stage = None
        if row == scoring.ROW_CONFIRMED and outcome in (scoring.MISSED, scoring.WRONG, scoring.NEEDS_REVIEW):
            stage = STAGE_CHOICE if primaries_found else STAGE_SEARCH
            stages[stage] += 1
        if outcome in (scoring.RIGHT, scoring.WRONG, scoring.NEEDS_REVIEW):
            pick = next((c for c in candidates if c.get("is_llm_choice")), None)
            for fb in (pick or {}).get("found_by") or []:
                pick_found_by.setdefault(outcome, Counter())[fb] += 1
        scored[r["item_id"]] = {"outcome": outcome, "detail": {
            "row": row, "reviewer_calls": ds_calls, "reviewer_primary": primaries,
            "reviewer_primary_found": primaries_found, "lost_at": stage,
        }}
    m = scoring.metrics(pairs)
    m["diagnostics"] = {
        "by_search_status": dict(by_status),
        "confirmed_paper_lost_at": dict(stages),
        "pick_found_by": {k: dict(v) for k, v in pick_found_by.items()},
    }
    return scored, m


# --------------------------------------------------------------------------- #
# Running
# --------------------------------------------------------------------------- #

def load_contexts(cursor, dataset_ids: Sequence[str]) -> List[Dict[str, Any]]:
    """What the search is told about each dataset, as the weekly search builds it."""
    cursor.execute(
        """
        SELECT dataset_id, title, COALESCE(NULLIF(full_description, ''), description), contributors, created_at
          FROM dandi_dataset WHERE dataset_id = ANY(%s) ORDER BY dataset_id
        """,
        (list(dataset_ids),),
    )
    return [{"source": answer_key.SOURCE, "dataset_id": ds, "title": title, "description": desc,
             "contributors": contributor_names(contrib), "authors": author_names(contrib),
             "created": dataset_year(created)} for ds, title, desc, contrib, created in cursor.fetchall()]


def clean_models(models: Sequence[str]) -> List[str]:
    out = list(dict.fromkeys(m.strip() for m in models if m and m.strip()))
    if not out:
        raise ValueError("No model given")
    bad = [m for m in out if not uses_openrouter(m)]
    if bad:
        raise ValueError(f"Not OpenRouter model slugs (vendor/model): {bad}")
    return out


def _error_result(message: str, kind: str = "exception") -> Dict[str, Any]:
    return {"status": STATUS_ERROR, "candidates": [], "choice_doi": None, "confidence": None, "reasoning": None,
            "cost_usd": 0.0, "memory": {}, "warnings": [], "error": message, "error_kind": kind, "fatal": False}


def _detail(ctx: Mapping[str, Any], result: Mapping[str, Any]) -> Dict[str, Any]:
    candidates = [{k: c.get(k) for k in CANDIDATE_KEYS} for c in result.get("candidates") or []]
    pick = next((c for c in candidates if c.get("is_llm_choice")), None)
    return {
        "source": ctx["source"], "dataset_id": ctx["dataset_id"], "title": ctx.get("title"),
        "status": result.get("status"), "pick": pick, "confidence": result.get("confidence"),
        "reasoning": result.get("reasoning"), "candidates": candidates,
        "memory_outcome": (result.get("memory") or {}).get("outcome"),
        "warnings": result.get("warnings") or [], "error_kind": result.get("error_kind"),
    }


def search_dataset(ctx: Mapping[str, Any], models: Sequence[str], reasoning_effort: Optional[str],
                   dead: Dict[str, str], telemetry: Telemetry) -> Dict[str, Dict[str, Any]]:
    """
    One dataset, every model: {model: result}. The model-free searches run
    once; each model then answers the from-memory question and picks among the
    candidates. ``dead`` holds models that hit an error the next dataset would
    hit too (no credit, a rejected key); they are not asked again. A spent
    lookup quota (OpenAlex's daily budget) stops every model, and the datasets
    still waiting are answered without a request.
    """
    out: Dict[str, Dict[str, Any]] = {}

    def stopped(model: str) -> Dict[str, Any]:
        return _error_result(f"Not asked: {dead[model]}", "model_stopped")

    def stop_every_model(reason: str) -> None:
        # A spent lookup quota is the run's, not one model's: no dataset after
        # this one can be searched, for any model.
        for model in models:
            dead.setdefault(model, reason)

    if all(model in dead for model in models):  # nobody left to ask: do not spend the searches
        return {model: stopped(model) for model in models}
    with requests.Session() as session:
        try:
            groups = search_candidates(session, dict(ctx), telemetry=telemetry)
        except ApiQuotaExhausted as exc:
            reason = f"Lookup quota spent: {exc}"
            stop_every_model(reason)
            return {model: _error_result(reason, ERROR_KIND_QUOTA) for model in models}
        except Exception as exc:  # no answer from a search: nothing for any model to choose among
            failed = _error_result(f"{type(exc).__name__}: {exc}", "lookup_failed")
            return {model: dict(failed) for model in models}
        works: Dict[str, Optional[Dict[str, Any]]] = {}
        for model in models:
            if model in dead:
                out[model] = stopped(model)
                continue
            try:
                result = propose_for_dataset(session, dict(ctx), telemetry=telemetry, model=model,
                                             reasoning_effort=reasoning_effort, search_groups=groups,
                                             work_cache=works)
            except Exception as exc:  # one dataset's failure must not lose the run
                logger.exception("%s %s: %s failed", ctx["source"], ctx["dataset_id"], model)
                result = _error_result(f"{type(exc).__name__}: {exc}")
            if result.get("fatal"):
                reason = str(result.get("error") or "fatal error")
                if result.get("error_kind") == ERROR_KIND_QUOTA:
                    stop_every_model(f"Lookup quota spent: {reason}")
                else:
                    dead[model] = reason
            out[model] = result
    return out


def run(models: Sequence[str], *, limit: Optional[int] = None, dataset_ids: Optional[Sequence[str]] = None,
        workers: int = 8, reasoning_effort: Optional[str] = DEFAULT_REASONING_EFFORT,
        run_group: Optional[str] = None, started_by: Optional[str] = None, write: bool = True,
        use_review_tab: bool = True, contexts: Optional[List[Dict[str, Any]]] = None,
        calls: Optional[Dict[str, Dict[str, str]]] = None, log: Callable[[str], None] = logger.info,
        ) -> Dict[str, Any]:
    """
    Run the benchmark for ``models`` and return the report:
    {"run_group", "answer_key", "missing_datasets", "runs": [{"run_id", "model", "status", "metrics",
    "cost_usd", "seconds", "error", "results"}]}.

    ``write=False`` stores nothing. ``contexts`` and ``calls`` replace what is
    read from the database (tests).
    """
    models = clean_models(models)
    ids = answer_key.target_datasets(limit, dataset_ids)
    run_group = run_group or f"cli-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    params = {"limit": limit, "dataset_ids": list(dataset_ids or []), "workers": workers,
              "use_review_tab": use_review_tab, "models": models}
    about: Dict[str, Any] = {}
    run_ids: Dict[str, Optional[int]] = {m: None for m in models}

    if contexts is None or calls is None or write:
        with get_db_connection() as conn:
            cur = conn.cursor()
            if write:
                store.ensure_tables(cur)
            if calls is None:
                calls, about = answer_key.load(cur, dataset_ids=ids, use_review_tab=use_review_tab)
            if contexts is None:
                contexts = load_contexts(cur, ids)
            if write:
                for model in models:
                    run_ids[model] = store.start_run(
                        cur, BENCHMARK, run_group, model=model, reasoning_effort=reasoning_effort,
                        prompt_version=PROMPT_VERSION, params={**params, "answer_key": about},
                        started_by=started_by)
    missing = sorted(set(ids) - {c["dataset_id"] for c in contexts})
    if missing:
        log(f"Not in dandi_dataset, left out: {missing}")
    log(f"Primary-paper benchmark {run_group}: {len(contexts)} datasets x {len(models)} model(s) {models}")

    started = time.monotonic()
    dead: Dict[str, str] = {}
    telemetries: List[Telemetry] = []
    rows: Dict[str, List[Dict[str, Any]]] = {m: [] for m in models}
    pending: List[Tuple[str, Dict[str, Any]]] = []

    def flush() -> None:
        if not write or not pending:
            pending.clear()
            return
        with get_db_connection() as conn:
            cur = conn.cursor()
            for model, row in pending:
                store.save_result(cur, run_ids[model], row["item_id"], answer=row["answer"], outcome=None,
                                  detail=row["detail"], cost_usd=row["cost_usd"], error=row["error"])
        pending.clear()

    def one(ctx: Dict[str, Any]) -> Tuple[Dict[str, Any], Dict[str, Dict[str, Any]]]:
        tel = Telemetry()
        telemetries.append(tel)
        return ctx, search_dataset(ctx, models, reasoning_effort, dead, tel)

    try:
        with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
            futures = [pool.submit(one, ctx) for ctx in contexts]
            for done, future in enumerate(as_completed(futures), 1):
                ctx, by_model = future.result()
                for model, result in by_model.items():
                    row = {"item_id": answer_key.item_id(ctx["dataset_id"]), "answer": result.get("choice_doi"),
                           "detail": _detail(ctx, result), "cost_usd": float(result.get("cost_usd") or 0),
                           "error": result.get("error")}
                    rows[model].append(row)
                    pending.append((model, row))
                    log(f"[{done}/{len(contexts)}] {ctx['dataset_id']} {model}: {result.get('status')}"
                        f"{' -> ' + result['choice_doi'] if result.get('choice_doi') else ''}"
                        f"{' error=' + str(result.get('error')) if result.get('error') else ''}")
                if done % FLUSH_EVERY == 0:
                    flush()
        flush()
    except BaseException as exc:
        if write:
            with get_db_connection() as conn:
                cur = conn.cursor()
                for model in models:
                    store.finish_run(cur, run_ids[model], status=store.STATUS_FAILED, metrics=None,
                                     items=len(rows[model]), cost_usd=sum(r["cost_usd"] for r in rows[model]),
                                     seconds=round(time.monotonic() - started),
                                     error=f"{type(exc).__name__}: {exc}")
        raise

    seconds = round(time.monotonic() - started)
    telemetry = Counter()
    for tel in telemetries:
        telemetry.update({k: v for k, v in tel.to_dict().items() if isinstance(v, (int, float))})
    report = {"run_group": run_group, "answer_key": about, "missing_datasets": missing, "seconds": seconds,
              "runs": []}
    for model in models:
        ordered = sorted(rows[model], key=lambda r: r["item_id"])
        scored, m = score_results(ordered, calls)
        m["diagnostics"]["search_telemetry"] = dict(telemetry)
        for r in ordered:
            r["outcome"] = scored[r["item_id"]]["outcome"]
            r["detail"] = {**r["detail"], **scored[r["item_id"]]["detail"]}
        cost = round(sum(r["cost_usd"] for r in ordered), 6)
        status = store.STATUS_FAILED if model in dead else store.STATUS_FINISHED
        if write:
            with get_db_connection() as conn:
                cur = conn.cursor()
                store.set_outcomes(cur, run_ids[model], scored, m)
                store.finish_run(cur, run_ids[model], status=status, metrics=m, items=len(ordered),
                                 cost_usd=cost, seconds=seconds, error=dead.get(model))
        report["runs"].append({"run_id": run_ids[model], "model": model, "reasoning_effort": reasoning_effort,
                               "status": status, "metrics": m, "cost_usd": cost, "seconds": seconds,
                               "error": dead.get(model), "results": ordered})
        log(scoring.format_report(m, title=f"\n{model}  (${cost:.2f}, {len(ordered)} datasets)"))
    if len(models) > 1:
        log("\n" + format_comparison(report["runs"]))
    return report


def rescore(log: Callable[[str], None] = logger.info) -> List[Dict[str, Any]]:
    """Score every stored run again with today's answer key. No searches, no AI calls."""
    out = []
    with get_db_connection() as conn:
        cur = conn.cursor()
        store.ensure_tables(cur)
        for r in store.runs(cur, BENCHMARK):
            if r["status"] == store.STATUS_RUNNING:
                continue
            results = store.results(cur, r["id"])
            ids = [answer_key.dataset_of(x["item_id"]) for x in results]
            use_tab = bool((r.get("params") or {}).get("use_review_tab", True))
            calls, _about = answer_key.load(cur, dataset_ids=ids, use_review_tab=use_tab)
            scored, m = score_results(results, calls)
            old = (r.get("metrics") or {}).get("diagnostics") or {}
            for keep in ("search_telemetry",):
                if keep in old:
                    m["diagnostics"][keep] = old[keep]
            store.set_outcomes(cur, r["id"], scored, m)
            out.append({"run_id": r["id"], "model": r["model"], "metrics": m, "cost_usd": float(r["cost_usd"] or 0),
                        "status": r["status"]})
            log(scoring.format_report(m, title=f"\nrun {r['id']}  {r['model']}"))
    return out


def format_comparison(runs: Sequence[Mapping[str, Any]]) -> str:
    """One line per model: the scores side by side."""
    pct = scoring._pct
    lines = [f"{'Model':<38}{'Precision':>10}{'(range)':>18}{'Recall':>9}{'F1':>8}{'Needs review':>14}{'Cost':>9}"]
    for r in runs:
        m = r["metrics"]
        lines.append(
            f"{str(r['model'])[:37]:<38}{pct(m['precision']):>10}"
            f"{pct(m['precision_min']) + '-' + pct(m['precision_max']):>18}"
            f"{pct(m['recall']):>9}{pct(m['f1']):>8}{m['needs_review']:>14}{'$' + format(r['cost_usd'], '.2f'):>9}"
            + ("  (did not finish)" if r.get("status") == store.STATUS_FAILED else ""))
    return "\n".join(lines)


# --------------------------------------------------------------------------- #
# Command line
# --------------------------------------------------------------------------- #

def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description="Primary-paper benchmark: the AI search scored against the manual review.")
    ap.add_argument("--models", default=DEFAULT_MODEL,
                    help=f"Comma-separated OpenRouter model slugs. Default: {DEFAULT_MODEL}")
    ap.add_argument("--reasoning-effort", default=DEFAULT_REASONING_EFFORT)
    ap.add_argument("--limit", type=int, default=None, help="Only the first N datasets (a quick look).")
    ap.add_argument("--datasets", default="", help="Comma-separated dataset IDs from the manual review.")
    ap.add_argument("--workers", type=int, default=8, help="Datasets searched at once.")
    ap.add_argument("--no-write", action="store_true", help="Store nothing in the eval tables.")
    ap.add_argument("--no-review-tab", action="store_true",
                    help="Score against the review file and benchmark judgments only, not the review tab's calls.")
    ap.add_argument("--out", default=None, help="Also write the full report to this JSON file.")
    ap.add_argument("--rescore", action="store_true",
                    help="Score the stored runs again with today's answer key; runs nothing.")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.WARNING, format="%(message)s")
    if args.rescore:
        rescored = rescore(log=print)
        print(f"\n{len(rescored)} run(s) scored again.")
        return 0
    report = run(
        [m for m in args.models.split(",")], limit=args.limit,
        dataset_ids=[d for d in args.datasets.split(",") if d.strip()] or None, workers=args.workers,
        reasoning_effort=(args.reasoning_effort or None) if args.reasoning_effort != "none" else None,
        started_by="command line", write=not args.no_write, use_review_tab=not args.no_review_tab, log=print)
    if args.out:
        with open(args.out, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=1, default=str)
    return 1 if any(r["status"] == store.STATUS_FAILED for r in report["runs"]) else 0


if __name__ == "__main__":
    sys.exit(main())
