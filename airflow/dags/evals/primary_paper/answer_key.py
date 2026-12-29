"""
The answer key of the primary-paper benchmark: every call a person has made on
a paper of one of the benchmark's datasets.

The datasets are the 163 DANDI datasets of find_reuse's manual review
(utils/find_reuse_review_calls.py). Their calls come from three places, each
later one overriding the earlier for the same dataset and paper:

    review_file   find_reuse's review itself: 89 primary, 123 not_primary, 9 unsure
    review_tab    calls in the site's primary-paper review tab
                  (primary_paper_candidates.review_call), so a paper judged
                  there is not judged again here. The tab also holds the file's
                  own calls and the resolver's exclusion list (known wrong).
                  A file call a reviewer cleared in the tab is dropped: the
                  paper is nobody's call until someone judges it again.
    judgment      calls made on a benchmark pick (eval_judgments)

A judgment never reaches the review tab or a dataset page: it only scores the
benchmark. The key therefore grows as people judge picks, and every stored run
can be scored again with it (runner.rescore).
"""

from __future__ import annotations

from collections import Counter
from typing import Any, Dict, List, Optional, Sequence, Tuple

from utils.find_reuse_review_calls import REVIEW_CALLS
from utils.primary_paper_search import FOUND_BY_FIND_REUSE_REVIEW

from evals import store
from evals.primary_paper import BENCHMARK
from evals.primary_paper.scoring import CALL_NOT_PRIMARY, CALL_PRIMARY, CALL_UNSURE

SOURCE = "DANDI"
CALLS = (CALL_PRIMARY, CALL_NOT_PRIMARY, CALL_UNSURE)

ORIGIN_REVIEW_FILE = "review_file"
ORIGIN_REVIEW_TAB = "review_tab"
ORIGIN_JUDGMENT = "judgment"


def item_id(dataset_id: str, source: str = SOURCE) -> str:
    return f"{source}:{dataset_id}"


def dataset_of(item: str) -> str:
    return item.split(":", 1)[1] if ":" in item else item


def target_datasets(limit: Optional[int] = None, dataset_ids: Optional[Sequence[str]] = None) -> List[str]:
    """The benchmark's datasets, in a fixed order; ``dataset_ids`` narrows them, ``limit`` cuts them short."""
    ids = sorted(REVIEW_CALLS)
    if dataset_ids:
        wanted = {str(d).strip() for d in dataset_ids}
        unknown = sorted(wanted - set(ids))
        if unknown:
            raise ValueError(f"Not in the manual review, so they cannot be scored: {unknown}")
        ids = [d for d in ids if d in wanted]
    return ids[:limit] if limit else ids


def review_file_calls() -> Dict[str, Dict[str, str]]:
    """{dataset_id: {doi (lowercase): call}} from find_reuse's review."""
    return {ds: {doi.lower(): call for doi, (call, _note) in papers.items()} for ds, papers in REVIEW_CALLS.items()}


def _review_tab_calls(cursor, dataset_ids: Sequence[str]) -> List[Tuple[str, str, Optional[str]]]:
    """
    (dataset_id, doi, call) for the review tab's papers. ``call`` is None for a
    call a reviewer cleared on a paper that came from find_reuse's review: the
    paper still carries the import's mark, and its call is gone. A paper the
    search found and nobody called has no such mark and is not returned, so a
    database the review was never imported into keeps the file's calls.
    """
    cursor.execute("SELECT to_regclass('public.primary_paper_candidates') IS NOT NULL")
    if not cursor.fetchone()[0]:
        return []
    cursor.execute(
        """
        SELECT dataset_id, lower(doi), review_call
          FROM primary_paper_candidates
         WHERE source = %s AND dataset_id = ANY(%s)
           AND (review_call = ANY(%s) OR (review_call IS NULL AND %s = ANY(found_by)))
        """,
        (SOURCE, list(dataset_ids), list(CALLS), FOUND_BY_FIND_REUSE_REVIEW),
    )
    return [(str(ds), doi, call) for ds, doi, call in cursor.fetchall()]


def load(cursor=None, *, dataset_ids: Optional[Sequence[str]] = None, use_review_tab: bool = True,
         ) -> Tuple[Dict[str, Dict[str, str]], Dict[str, Any]]:
    """
    (calls, about). ``calls``: {dataset_id: {doi: call}} for the benchmark's
    datasets. ``about`` says where the calls came from, for the run's record.
    Without a cursor only the review file is read.
    """
    ids = list(dataset_ids) if dataset_ids is not None else sorted(REVIEW_CALLS)
    file_calls = review_file_calls()
    calls = {ds: dict(file_calls.get(ds, {})) for ds in ids}
    origins = Counter({ORIGIN_REVIEW_FILE: sum(len(c) for c in calls.values())})
    if cursor is not None:
        if use_review_tab:
            for ds, doi, call in _review_tab_calls(cursor, ids):
                if calls[ds].get(doi) != call:  # the file's own calls are in the tab too, unchanged
                    origins[ORIGIN_REVIEW_TAB] += 1
                if call is None:  # cleared in the tab: nobody's call any more, so a pick of it needs review
                    calls[ds].pop(doi, None)
                else:
                    calls[ds][doi] = call
        cursor.execute("SELECT to_regclass(%s) IS NOT NULL", (f"public.{store.JUDGMENTS_TABLE}",))
        judged = store.judgments(cursor, BENCHMARK, [item_id(ds) for ds in ids]) if cursor.fetchone()[0] else []
        for j in judged:
            ds = dataset_of(j["item_id"])
            doi = str(j["answer"]).lower()
            if ds in calls and j["call"] in CALLS:
                if calls[ds].get(doi) != j["call"]:
                    origins[ORIGIN_JUDGMENT] += 1
                calls[ds][doi] = j["call"]
    by_call = Counter(call for papers in calls.values() for call in papers.values())
    about = {
        "datasets": len(ids),
        "calls": sum(by_call.values()),
        "by_call": dict(by_call),
        "added_or_changed_by": {k: v for k, v in origins.items() if k != ORIGIN_REVIEW_FILE},
        "review_file_calls": origins[ORIGIN_REVIEW_FILE],
    }
    return calls, about
