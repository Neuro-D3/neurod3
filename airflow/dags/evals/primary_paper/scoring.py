"""
Score the primary-paper search against the reviewers' calls. Pure functions:
no database, no network.

One outcome per dataset, from the paper the search picked (or none) and the
calls reviewers made on that dataset's papers:

    right          picked a paper a reviewer called primary
    wrong          picked a paper a reviewer called not primary
    needs_review   picked a paper no reviewer has judged (or one called unsure).
                   It may be right: a person has to look.
    missed         reviewers confirmed a paper, the search picked none
    correct_none   reviewers confirmed no paper, the search picked none
    error          the search did not finish; left out of every score

The confusion matrix has a row per kind of dataset, ``confirmed`` (reviewers
called at least one paper primary) and ``none_confirmed``, and the outcomes as
columns. Precision, recall and F1 follow the usual definitions:

    TP = right
    FP = wrong
    FN = missed, plus wrong picks on a dataset with a confirmed paper
         (the reviewers' paper was not picked)
    TN = correct_none

A needs_review pick is neither TP nor FP until someone judges it, so precision
is the share of *judged* picks that are right, and ``precision_min`` /
``precision_max`` say where it can end up once every pick is judged. Recall is
counted over the datasets with a confirmed paper; ``recall_max`` adds the
needs_review picks on those datasets, which may turn out to be a second
primary paper (a preprint and its published version, for example).
"""

from __future__ import annotations

from collections import Counter
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple

CALL_PRIMARY = "primary"
CALL_NOT_PRIMARY = "not_primary"
CALL_UNSURE = "unsure"

RIGHT = "right"
WRONG = "wrong"
NEEDS_REVIEW = "needs_review"
MISSED = "missed"
CORRECT_NONE = "correct_none"
ERROR = "error"
OUTCOMES = (RIGHT, WRONG, NEEDS_REVIEW, MISSED, CORRECT_NONE, ERROR)

ROW_CONFIRMED = "confirmed"
ROW_NONE_CONFIRMED = "none_confirmed"
ROWS = (ROW_CONFIRMED, ROW_NONE_CONFIRMED)

OUTCOME_LABELS = {
    RIGHT: "Right paper",
    WRONG: "Wrong paper",
    NEEDS_REVIEW: "Needs review",
    MISSED: "Missed",
    CORRECT_NONE: "Correctly none",
    ERROR: "Search failed",
}
ROW_LABELS = {
    ROW_CONFIRMED: "Reviewers confirmed a paper",
    ROW_NONE_CONFIRMED: "Reviewers confirmed none",
}


def row_of(calls: Mapping[str, str]) -> str:
    """Which row a dataset is in, from its calls (doi -> call)."""
    return ROW_CONFIRMED if CALL_PRIMARY in calls.values() else ROW_NONE_CONFIRMED


def score_pick(calls: Mapping[str, str], pick_doi: Optional[str], *, failed: bool = False) -> Tuple[str, str]:
    """
    (row, outcome) for one dataset. ``calls`` maps a DOI to the reviewers' call
    on it; DOIs are compared without regard to case. ``failed``: the search did
    not finish, so there is nothing to score.
    """
    by_doi = {str(doi).lower(): call for doi, call in calls.items()}
    row = row_of(by_doi)
    if failed:
        return row, ERROR
    pick = (pick_doi or "").strip().lower()
    if not pick:
        return row, MISSED if row == ROW_CONFIRMED else CORRECT_NONE
    call = by_doi.get(pick)
    if call == CALL_PRIMARY:
        return row, RIGHT
    if call == CALL_NOT_PRIMARY:
        return row, WRONG
    return row, NEEDS_REVIEW


def _ratio(num: int, den: int) -> Optional[float]:
    return round(num / den, 4) if den else None


def confusion_matrix(scored: Iterable[Tuple[str, str]]) -> Dict[str, Dict[str, int]]:
    """Counts per row and outcome, with every cell present (zero when empty)."""
    counts = Counter(scored)
    return {row: {outcome: counts.get((row, outcome), 0) for outcome in OUTCOMES} for row in ROWS}


def metrics(scored: Iterable[Tuple[str, str]]) -> Dict[str, Any]:
    """The matrix and the scores read off it, for a run's (row, outcome) pairs."""
    matrix = confusion_matrix(scored)
    confirmed, none = matrix[ROW_CONFIRMED], matrix[ROW_NONE_CONFIRMED]
    tp = confirmed[RIGHT] + none[RIGHT]          # none[RIGHT] is always 0: a right pick makes the row confirmed
    fp = confirmed[WRONG] + none[WRONG]
    pending = confirmed[NEEDS_REVIEW] + none[NEEDS_REVIEW]
    fn = confirmed[MISSED] + confirmed[WRONG]
    tn = none[CORRECT_NONE]
    errors = confirmed[ERROR] + none[ERROR]
    picks = tp + fp + pending
    confirmed_datasets = sum(v for k, v in confirmed.items() if k != ERROR)
    precision = _ratio(tp, tp + fp)
    recall = _ratio(tp, confirmed_datasets)
    if precision is None or recall is None:
        f1 = None
    elif precision + recall == 0:  # every judged pick wrong: a real score of zero, not a missing one
        f1 = 0.0
    else:
        f1 = round(2 * precision * recall / (precision + recall), 4)
    return {
        "matrix": matrix,
        "datasets": sum(sum(r.values()) for r in matrix.values()),
        "scored": sum(sum(r.values()) for r in matrix.values()) - errors,
        "errors": errors,
        "tp": tp, "fp": fp, "fn": fn, "tn": tn,
        "needs_review": pending,
        "picks": picks,
        "picks_judged": tp + fp,
        "precision": precision,
        "precision_min": _ratio(tp, picks),
        "precision_max": _ratio(tp + pending, picks),
        "recall": recall,
        "recall_max": _ratio(tp + confirmed[NEEDS_REVIEW], confirmed_datasets),
        "f1": f1,
        "confirmed_datasets": confirmed_datasets,
        "none_confirmed_datasets": sum(v for k, v in none.items() if k != ERROR),
    }


def _pct(value: Optional[float]) -> str:
    return "n/a" if value is None else f"{value * 100:.1f}%"


def format_report(m: Mapping[str, Any], title: str = "") -> str:
    """The matrix and scores as plain text, for a log or a terminal."""
    matrix = m["matrix"]
    columns = [RIGHT, WRONG, NEEDS_REVIEW, MISSED, CORRECT_NONE]
    lines: List[str] = []
    if title:
        lines.append(title)
    head = f"{'':<34}" + "".join(f"{OUTCOME_LABELS[c]:>16}" for c in columns)
    lines.append(head)
    for row in ROWS:
        total = sum(v for k, v in matrix[row].items() if k != ERROR)
        lines.append(f"{ROW_LABELS[row] + f' ({total})':<34}" + "".join(f"{matrix[row][c]:>16}" for c in columns))
    lines.append("")
    lines.append(f"TP {m['tp']}   FP {m['fp']}   FN {m['fn']}   TN {m['tn']}   needs review {m['needs_review']}"
                 + (f"   search failed {m['errors']}" if m["errors"] else ""))
    lines.append(f"Precision {_pct(m['precision'])} on the {m['picks_judged']} judged picks of {m['picks']}"
                 f" (between {_pct(m['precision_min'])} and {_pct(m['precision_max'])} once all are judged)")
    lines.append(f"Recall    {_pct(m['recall'])} of the {m['confirmed_datasets']} datasets with a confirmed paper"
                 f" (up to {_pct(m['recall_max'])})")
    lines.append(f"F1        {_pct(m['f1'])}")
    return "\n".join(lines)
