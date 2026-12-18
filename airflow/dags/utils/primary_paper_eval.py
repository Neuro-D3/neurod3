"""
Score the primary-paper search against find_reuse's review, which is the only
answer key we have: 163 DANDI datasets where a person called proposed papers
primary, not_primary or unsure (utils/find_reuse_review_calls.py).

Writes nothing to the database. Run inside the Airflow container:

    cd /opt/airflow/dags && python -m utils.primary_paper_eval --out /tmp/eval.json [--limit 20] [--workers 8]

For each dataset the search runs as the DAG would, except that nothing is
excluded (the reviewer's rejections are what we score against). Outcomes:

    match           chose a paper the reviewer called primary
    other_primary   the reviewer confirmed a paper, we chose a different one
    known_wrong     chose a paper the reviewer called not_primary
    unknown         chose a paper the reviewer never saw (needs a person)
    missed          the reviewer confirmed a paper, we chose none
    agree_none      the reviewer confirmed none, and we chose none

find_reuse's own from-memory picks, for comparison: 38 of 159 confirmed.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List

import requests

from utils.database import get_db_connection
from utils.find_reuse_core import Telemetry
from utils.find_reuse_review_calls import CALL_NOT_PRIMARY, CALL_PRIMARY, REVIEW_CALLS
from utils.primary_paper_search import (
    DEFAULT_MODEL,
    DEFAULT_REASONING_EFFORT,
    author_names,
    contributor_names,
    dataset_year,
    propose_for_dataset,
)


def score(dataset_id: str, choice_doi: str | None) -> str:
    calls = {doi.lower(): call for doi, (call, _note) in REVIEW_CALLS[dataset_id].items()}
    has_primary = CALL_PRIMARY in calls.values()
    if not choice_doi:
        return "missed" if has_primary else "agree_none"
    call = calls.get(choice_doi.lower())
    if call == CALL_PRIMARY:
        return "match"
    if call == CALL_NOT_PRIMARY:
        return "known_wrong"
    return "other_primary" if has_primary else "unknown"


def load_contexts(ids: List[str]) -> List[Dict[str, Any]]:
    with get_db_connection() as conn:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT dataset_id, title, COALESCE(NULLIF(full_description, ''), description), contributors, created_at
            FROM dandi_dataset WHERE dataset_id = ANY(%s) ORDER BY dataset_id
            """,
            (ids,),
        )
        rows = cur.fetchall()
    return [{"source": "DANDI", "dataset_id": ds, "title": title, "description": desc,
             "contributors": contributor_names(contrib), "authors": author_names(contrib),
             "created": dataset_year(created)} for ds, title, desc, contrib, created in rows]


def run(limit: int | None, workers: int, model: str, effort: str | None) -> Dict[str, Any]:
    ids = sorted(REVIEW_CALLS)[:limit] if limit else sorted(REVIEW_CALLS)
    contexts = load_contexts(ids)
    missing = sorted(set(ids) - {c["dataset_id"] for c in contexts})
    started = time.monotonic()

    def one(ctx):
        with requests.Session() as session:
            tel = Telemetry()
            try:
                r = propose_for_dataset(session, ctx, telemetry=tel, model=model, reasoning_effort=effort)
            except Exception as exc:
                r = {"status": "error", "candidates": [], "choice_doi": None, "error": f"{type(exc).__name__}: {exc}",
                     "cost_usd": 0.0, "confidence": None, "reasoning": None, "memory": {}}
        cands = r["candidates"]
        calls = REVIEW_CALLS[ctx["dataset_id"]]
        primaries = [d for d, (c, _n) in calls.items() if c == CALL_PRIMARY]
        found = {c["doi"].lower() for c in cands}
        out = {
            "dataset_id": ctx["dataset_id"], "title": ctx["title"], "status": r["status"],
            "choice_doi": r.get("choice_doi"), "confidence": r.get("confidence"), "reasoning": r.get("reasoning"),
            "outcome": score(ctx["dataset_id"], r.get("choice_doi")) if r["status"] != "error" else "error",
            "reviewer_primary": primaries,
            "reviewer_primary_among_candidates": [d for d in primaries if d.lower() in found],
            "candidates": [{k: c.get(k) for k in ("doi", "title", "year", "found_by", "llm_verdict", "is_llm_choice")}
                           for c in cands],
            "memory_outcome": (r.get("memory") or {}).get("outcome"),
            "cost_usd": r.get("cost_usd") or 0.0, "error": r.get("error"),
        }
        print(f"{out['dataset_id']} {out['outcome']:<14} conf={out['confidence']} choice={out['choice_doi']} "
              f"reviewer={primaries}", flush=True)
        return out

    with ThreadPoolExecutor(max_workers=workers) as pool:
        results = list(pool.map(one, contexts))
    outcomes = Counter(r["outcome"] for r in results)
    confirmed = [r for r in results if r["reviewer_primary"]]
    summary = {
        "datasets": len(results), "missing_from_db": missing, "model": model, "reasoning_effort": effort,
        "outcomes": dict(outcomes),
        "reviewer_confirmed_datasets": len(confirmed),
        "match_rate_on_confirmed": round(outcomes["match"] / len(confirmed), 3) if confirmed else None,
        "reviewer_primary_found_as_candidate": sum(1 for r in confirmed if r["reviewer_primary_among_candidates"]),
        "chosen": sum(1 for r in results if r["choice_doi"]),
        "chosen_correct_share": round(outcomes["match"] / max(1, outcomes["match"] + outcomes["known_wrong"]
                                                           + outcomes["other_primary"]), 3),
        "by_confidence": {
            band: dict(Counter(r["outcome"] for r in results if r["choice_doi"] and r["confidence"] is not None
                               and lo <= r["confidence"] <= hi))
            for band, (lo, hi) in {"9-10": (9, 10), "7-8": (7, 8), "1-6": (1, 6)}.items()
        },
        "found_by_of_matches": dict(Counter(
            fb for r in results if r["outcome"] == "match"
            for c in r["candidates"] if c["is_llm_choice"] for fb in c["found_by"])),
        "cost_usd": round(sum(r["cost_usd"] for r in results), 4),
        "seconds": round(time.monotonic() - started),
    }
    return {"summary": summary, "results": results}


def main(argv: List[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--out", required=True)
    ap.add_argument("--limit", type=int, default=None)
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--model", default=DEFAULT_MODEL)
    ap.add_argument("--reasoning-effort", default=DEFAULT_REASONING_EFFORT)
    args = ap.parse_args(argv)
    report = run(args.limit, args.workers, args.model, args.reasoning_effort or None)
    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=1, default=str)
    print(json.dumps(report["summary"], indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
