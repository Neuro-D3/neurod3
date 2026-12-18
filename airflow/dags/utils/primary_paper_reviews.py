"""
Review tables for the weekly primary-paper search (dags/primary_paper_search.py).

``primary_paper_reviews``: one row per dataset the search has looked at.
``status`` says where it stands:

    proposed       the model chose a paper; waiting for a person
    none_chosen    candidates were found but the model called none primary;
                   waiting for a person (lower priority)
    no_candidates  nothing was found; nothing to review
    error          the search or the model failed; retried on the next run
    confirmed      a person called at least one candidate primary
    rejected       a person called every candidate not primary
    unsure         a person could not decide

``primary_paper_candidates``: the papers proposed for a dataset, each with how
it was found (``found_by``, the linkage) and the evidence for it, the model's
per-paper verdict, and a person's call (``review_call``: primary /
not_primary / unsure). Calls are never overwritten by a later search, and a
paper called not_primary is never proposed again for that dataset.

``primary_paper_search_runs``: one row per DAG run.

``primary_paper_removals``: one row per paper ``primary_paper_apply`` took off
the site because its review no longer calls it primary: the call, who made it
and when, and how many citation links and reuse labels went with it.

find_reuse's review (utils/find_reuse_review_calls.py) and the DANDI
resolver's exclusion list are loaded as reviewed candidates, so Ben's calls
count and known-wrong papers are never proposed.
Nothing here writes a dataset's primary paper; confirmations are applied by the
DANDI resolver (phase 2b). Taking one off again is ``unmap_papers``.
"""

from __future__ import annotations

import logging
from typing import Any, Dict, Iterable, List, Optional, Sequence

from psycopg2.extras import Json

from utils.database import _existing_columns, apply_schema_ddl
from utils.dataset_status import SOURCE_TABLES, STATUS_NO_PAPER
from utils.find_reuse_core import normalize_doi
from utils.find_reuse_review_calls import (
    CALL_NOT_PRIMARY,
    CALL_PRIMARY,
    CALL_UNSURE,
    REVIEW_CALLS,
    REVIEWER as FIND_REUSE_REVIEWER,
)
from utils.primary_paper_search import FOUND_BY_EXCLUSION_LIST, FOUND_BY_FIND_REUSE_REVIEW

logger = logging.getLogger(__name__)

REVIEWS_TABLE = "primary_paper_reviews"
CANDIDATES_TABLE = "primary_paper_candidates"
RUNS_TABLE = "primary_paper_search_runs"
REMOVALS_TABLE = "primary_paper_removals"

STATUS_PROPOSED = "proposed"
STATUS_NONE_CHOSEN = "none_chosen"
STATUS_NO_CANDIDATES = "no_candidates"
STATUS_ERROR = "error"
STATUS_CONFIRMED = "confirmed"
STATUS_REJECTED = "rejected"
STATUS_UNSURE = "unsure"
SEARCH_STATUSES = (STATUS_PROPOSED, STATUS_NONE_CHOSEN, STATUS_NO_CANDIDATES, STATUS_ERROR)
HUMAN_STATUSES = (STATUS_CONFIRMED, STATUS_REJECTED, STATUS_UNSURE)
REVIEW_CALLS_ALLOWED = (CALL_PRIMARY, CALL_NOT_PRIMARY, CALL_UNSURE)

# Daily apply runs that may leave a dataset's confirmed paper unmapped before
# it is given up on. A new call on the dataset starts the count again.
MAX_APPLY_ATTEMPTS = 5

DDL = f"""
CREATE TABLE IF NOT EXISTS {REVIEWS_TABLE} (
    id SERIAL PRIMARY KEY,
    source TEXT NOT NULL,
    dataset_id TEXT NOT NULL,
    status TEXT NOT NULL,
    choice_doi TEXT,
    confidence INTEGER,
    reasoning TEXT,
    model TEXT,
    reasoning_effort TEXT,
    prompt_version INTEGER,
    cost_usd NUMERIC(12, 6),
    usage JSONB,
    memory JSONB,
    warnings JSONB,
    error TEXT,
    error_kind TEXT,
    dataset_updated_at TIMESTAMP,
    run_id TEXT,
    searched_at TIMESTAMPTZ,
    reviewed_by TEXT,
    reviewed_at TIMESTAMPTZ,
    review_note TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (source, dataset_id)
);
CREATE INDEX IF NOT EXISTS idx_primary_paper_reviews_status ON {REVIEWS_TABLE} (status);
-- When primary_paper_apply last mapped the dataset after a confirmation.
ALTER TABLE {REVIEWS_TABLE} ADD COLUMN IF NOT EXISTS applied_at TIMESTAMPTZ;
ALTER TABLE {REVIEWS_TABLE} ADD COLUMN IF NOT EXISTS applied_run_id TEXT;
-- Apply runs in a row that left a confirmed paper unmapped (MAX_APPLY_ATTEMPTS).
ALTER TABLE {REVIEWS_TABLE} ADD COLUMN IF NOT EXISTS apply_attempts INTEGER NOT NULL DEFAULT 0;

CREATE TABLE IF NOT EXISTS {CANDIDATES_TABLE} (
    id SERIAL PRIMARY KEY,
    source TEXT NOT NULL,
    dataset_id TEXT NOT NULL,
    doi TEXT NOT NULL,
    title TEXT,
    authors JSONB,
    year INTEGER,
    venue TEXT,
    work_type TEXT,
    abstract TEXT,
    found_by TEXT[] NOT NULL DEFAULT '{{}}',
    evidence JSONB NOT NULL DEFAULT '{{}}'::jsonb,
    llm_verdict TEXT,
    llm_note TEXT,
    is_llm_choice BOOLEAN NOT NULL DEFAULT FALSE,
    review_call TEXT,
    reviewed_by TEXT,
    reviewed_at TIMESTAMPTZ,
    review_note TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_primary_paper_candidates_doi
    ON {CANDIDATES_TABLE} (source, dataset_id, lower(doi));

CREATE TABLE IF NOT EXISTS {RUNS_TABLE} (
    run_id TEXT PRIMARY KEY,
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    archives TEXT[],
    model TEXT,
    prompt_version INTEGER,
    datasets INTEGER,
    by_status JSONB,
    cost_usd NUMERIC(12, 6),
    telemetry JSONB,
    failed_batches TEXT[]
);

CREATE TABLE IF NOT EXISTS {REMOVALS_TABLE} (
    id SERIAL PRIMARY KEY,
    source TEXT NOT NULL,
    dataset_id TEXT NOT NULL,
    doi TEXT NOT NULL,
    doi_source TEXT,
    review_call TEXT,
    called_by TEXT,
    called_at TIMESTAMPTZ,
    call_note TEXT,
    citations INTEGER NOT NULL DEFAULT 0,
    classifications INTEGER NOT NULL DEFAULT 0,
    run_id TEXT,
    removed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_primary_paper_removals_dataset ON {REMOVALS_TABLE} (source, dataset_id);
"""


def ensure_review_tables(cursor) -> Dict[str, int]:
    return apply_schema_ddl(cursor, DDL)


def _status_from_calls(calls: Iterable[str]) -> str:
    calls = list(calls)
    if CALL_PRIMARY in calls:
        return STATUS_CONFIRMED
    if calls and all(c == CALL_NOT_PRIMARY for c in calls):
        return STATUS_REJECTED
    return STATUS_UNSURE


# Papers the DANDI resolver refuses as primary (utils/paper_resolution.py):
# background reviews and another dataset's data paper that DANDI metadata
# linked. Loaded as not_primary calls so the search never proposes them.
EXCLUSION_REVIEWER = "D3 exclusion list (paper_resolution.EXCLUDED_PRIMARY_PAPERS)"
# found_by of a candidate loaded from a known list rather than found by a search.
KNOWN_CALL_LINKAGES = (FOUND_BY_FIND_REUSE_REVIEW, FOUND_BY_EXCLUSION_LIST)


def _exclusion_calls() -> Dict[str, Dict[str, tuple]]:
    from utils.paper_resolution import EXCLUDED_PRIMARY_PAPERS  # heavier import; only needed here
    return {ds: {doi: (CALL_NOT_PRIMARY, reason) for doi, reason in papers.items()}
            for ds, papers in EXCLUDED_PRIMARY_PAPERS.items()}


def seed_known_calls(cursor, source: str = "DANDI") -> Dict[str, int]:
    """find_reuse's review and the resolver's exclusion list, loaded as reviewed candidates."""
    out = {"reviews": 0, "candidates": 0}
    if source != "DANDI":
        return out
    for calls, reviewer, found_by in ((REVIEW_CALLS, FIND_REUSE_REVIEWER, FOUND_BY_FIND_REUSE_REVIEW),
                                      (_exclusion_calls(), EXCLUSION_REVIEWER, FOUND_BY_EXCLUSION_LIST)):
        added = _seed_calls(cursor, source, calls, reviewer, found_by)
        out = {k: out[k] + added[k] for k in out}
    return out


def seed_find_reuse_review(cursor, source: str = "DANDI") -> Dict[str, int]:
    """Load find_reuse's review calls as reviewed candidates (see _seed_calls)."""
    return _seed_calls(cursor, source, REVIEW_CALLS, FIND_REUSE_REVIEWER, FOUND_BY_FIND_REUSE_REVIEW)


def _seed_calls(cursor, source: str, calls_by_dataset: Dict[str, Dict[str, tuple]], reviewer: str,
                found_by: str) -> Dict[str, int]:
    """
    Load known calls as reviewed candidates. Idempotent.

    A candidate takes a known call once: when this loads it for the first
    time, or when the search had found it and nobody has called it yet. A
    candidate already loaded from this list (``found_by`` says so) is left
    alone, so a call a person changed or cleared in the review tab is not put
    back by the next weekly run.

    A review row that exists keeps its search fields. When a call is set on
    one of its candidates, its status follows the calls, as it does after a
    call in the review tab.
    """
    reviews = candidates = 0
    for dataset_id, calls in calls_by_dataset.items():
        status = _status_from_calls(call for call, _note in calls.values())
        cursor.execute(
            f"""
            INSERT INTO {REVIEWS_TABLE} (source, dataset_id, status, reviewed_by, reviewed_at)
            VALUES (%s, %s, %s, %s, now())
            ON CONFLICT (source, dataset_id) DO NOTHING
            """,
            (source, dataset_id, status, reviewer),
        )
        created = cursor.rowcount or 0
        reviews += created
        # The lock the review tab takes before it writes a call.
        cursor.execute(
            f"SELECT status FROM {REVIEWS_TABLE} WHERE source = %s AND dataset_id = %s FOR UPDATE",
            (source, dataset_id),
        )
        current_status = cursor.fetchone()[0]
        changed = 0
        for doi, (call, note) in calls.items():
            cursor.execute(
                f"""
                INSERT INTO {CANDIDATES_TABLE}
                    (source, dataset_id, doi, found_by, evidence, review_call, reviewed_by, reviewed_at, review_note)
                VALUES (%s, %s, %s, %s, %s, %s, %s, now(), %s)
                ON CONFLICT (source, dataset_id, lower(doi)) DO UPDATE SET
                    review_call = EXCLUDED.review_call, reviewed_by = EXCLUDED.reviewed_by,
                    reviewed_at = EXCLUDED.reviewed_at, review_note = EXCLUDED.review_note,
                    found_by = ARRAY(SELECT DISTINCT unnest({CANDIDATES_TABLE}.found_by || EXCLUDED.found_by)),
                    evidence = {CANDIDATES_TABLE}.evidence || EXCLUDED.evidence, updated_at = now()
                WHERE {CANDIDATES_TABLE}.review_call IS NULL
                  AND NOT (%s = ANY({CANDIDATES_TABLE}.found_by))
                """,
                (source, dataset_id, doi, [found_by],
                 Json({found_by: {"call": call, "reviewer": reviewer}}), call, reviewer,
                 note or None, found_by),
            )
            changed += cursor.rowcount or 0
        candidates += changed
        if changed and not created:
            _follow_calls(cursor, source, dataset_id, current_status, reviewer)
    return {"reviews": reviews, "candidates": candidates}


def _follow_calls(cursor, source: str, dataset_id: str, current_status: str, reviewer: str) -> None:
    """
    Set an existing review's status from the calls on its papers, after known
    calls were loaded onto them. The reviewer and date are filled in only when
    nobody is named yet.
    """
    cursor.execute(
        f"SELECT review_call FROM {CANDIDATES_TABLE} WHERE source = %s AND dataset_id = %s",
        (source, dataset_id),
    )
    status = _status_after_search([r[0] for r in cursor.fetchall()], current_status, current_status)
    if status == current_status:
        return
    cursor.execute(
        f"""
        UPDATE {REVIEWS_TABLE}
        SET status = %s, reviewed_by = COALESCE(reviewed_by, %s), reviewed_at = COALESCE(reviewed_at, now()),
            updated_at = now()
        WHERE source = %s AND dataset_id = %s
        """,
        (status, reviewer, source, dataset_id),
    )


def select_datasets(
    cursor,
    source: str,
    *,
    prompt_version: int,
    dataset_ids: Sequence[str] = (),
    rerun_existing: bool = False,
    limit: Optional[int] = None,
) -> List[Dict[str, Any]]:
    """
    Datasets to search: real datasets whose archive metadata names no paper
    (dataset_status = 'no_paper'), and

    * never searched, or last searched with another prompt version,
    * or changed in the archive since the last search,
    * or whose last search failed,

    never one a person confirmed. ``dataset_ids`` restricts the list (status is
    still required to be no_paper); ``rerun_existing`` searches again regardless
    of the rules above, except confirmed ones.
    """
    dataset_table, _map, _col = SOURCE_TABLES[source]
    have = {c.lower() for c in _existing_columns(cursor, dataset_table)}

    def col(name: str, fallback: str = "NULL") -> str:
        return f"d.{name}" if name in have else f"{fallback}"

    description = (f"COALESCE(NULLIF(d.full_description, ''), d.description)"
                   if "full_description" in have else col("description"))
    params: Dict[str, Any] = {"source": source, "no_paper": STATUS_NO_PAPER, "prompt_version": prompt_version,
                              "confirmed": STATUS_CONFIRMED, "error": STATUS_ERROR}
    rules = "" if rerun_existing else """
          AND (r.id IS NULL
               OR r.prompt_version IS DISTINCT FROM %(prompt_version)s
               OR r.status = %(error)s
               OR ({updated} IS NOT NULL AND r.dataset_updated_at IS DISTINCT FROM {updated}))""".format(
        updated=col("updated_at"))
    ids = ""
    if dataset_ids:
        ids = "AND d.dataset_id = ANY(%(ids)s)"
        params["ids"] = list(dataset_ids)
    lim = ""
    if limit:
        lim = "LIMIT %(limit)s"
        params["limit"] = int(limit)
    cursor.execute(
        f"""
        SELECT d.dataset_id, {col("title")} AS title, {description} AS description,
               {col("contributors")} AS contributors, {col("authors")} AS authors,
               {col("created_at")} AS created_at, {col("updated_at")} AS updated_at
        FROM {dataset_table} d
        LEFT JOIN {REVIEWS_TABLE} r ON r.source = %(source)s AND r.dataset_id = d.dataset_id
        WHERE d.dataset_status = %(no_paper)s
          AND (r.status IS NULL OR r.status <> %(confirmed)s)
          {rules}
          {ids}
        ORDER BY r.id IS NOT NULL, d.dataset_id
        {lim}
        """,
        params,
    )
    cols = [c[0] for c in cursor.description]
    return [dict(zip(cols, row)) for row in cursor.fetchall()]


def rejected_dois(cursor, source: str, dataset_id: str) -> List[str]:
    cursor.execute(
        f"SELECT doi FROM {CANDIDATES_TABLE} WHERE source = %s AND dataset_id = %s AND review_call = %s",
        (source, dataset_id, CALL_NOT_PRIMARY),
    )
    return [r[0] for r in cursor.fetchall()]


def save_proposal(
    cursor,
    source: str,
    dataset_id: str,
    result: Dict[str, Any],
    *,
    model: str,
    reasoning_effort: Optional[str],
    prompt_version: int,
    dataset_updated_at: Any,
    run_id: Optional[str],
) -> None:
    """
    Write one dataset's search result. Candidates a person already called are
    kept as they are (their search metadata is refreshed); unreviewed
    candidates from an earlier search are replaced, except one loaded from a
    known list (``KNOWN_CALL_LINKAGES``) whose call a person cleared: it stays,
    uncalled, so the weekly load does not bring its call back. A failed search
    does not touch the candidates or a person's status.

    A person's calls decide the status, as in the review tab
    (``_status_after_search``): the dataset goes back to waiting only when
    this search found a paper nobody has called. Who reviewed it, when, and
    their note are never cleared here.
    """
    # The review tab takes this lock before it writes a call, so a call made
    # while the search was running is either seen below or waits for this save.
    cursor.execute(
        f"SELECT status FROM {REVIEWS_TABLE} WHERE source = %s AND dataset_id = %s FOR UPDATE",
        (source, dataset_id),
    )
    row = cursor.fetchone()
    previous_status = row[0] if row else None

    status = result["status"]
    if status == STATUS_ERROR:
        cursor.execute(
            f"""
            INSERT INTO {REVIEWS_TABLE} (source, dataset_id, status, model, reasoning_effort, prompt_version,
                                         error, error_kind, run_id, searched_at, cost_usd)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, now(), %s)
            ON CONFLICT (source, dataset_id) DO UPDATE SET
                status = CASE WHEN {REVIEWS_TABLE}.status IN %s THEN EXCLUDED.status ELSE {REVIEWS_TABLE}.status END,
                error = EXCLUDED.error, error_kind = EXCLUDED.error_kind, run_id = EXCLUDED.run_id,
                searched_at = EXCLUDED.searched_at, updated_at = now()
            """,
            (source, dataset_id, STATUS_ERROR, model, reasoning_effort, prompt_version,
             result.get("error"), result.get("error_kind"), run_id, result.get("cost_usd") or 0,
             SEARCH_STATUSES),
        )
        return

    cursor.execute(
        f"""DELETE FROM {CANDIDATES_TABLE}
            WHERE source = %s AND dataset_id = %s AND review_call IS NULL AND NOT (found_by && %s)""",
        (source, dataset_id, list(KNOWN_CALL_LINKAGES)),
    )
    # Called candidates stay, but the model's verdict on them is this search's or none.
    cursor.execute(
        f"""UPDATE {CANDIDATES_TABLE} SET llm_verdict = NULL, llm_note = NULL, is_llm_choice = FALSE
            WHERE source = %s AND dataset_id = %s""",
        (source, dataset_id),
    )
    for cand in result["candidates"]:
        cursor.execute(
            f"""
            INSERT INTO {CANDIDATES_TABLE}
                (source, dataset_id, doi, title, authors, year, venue, work_type, abstract,
                 found_by, evidence, llm_verdict, llm_note, is_llm_choice)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (source, dataset_id, lower(doi)) DO UPDATE SET
                title = COALESCE(EXCLUDED.title, {CANDIDATES_TABLE}.title),
                authors = COALESCE(EXCLUDED.authors, {CANDIDATES_TABLE}.authors),
                year = COALESCE(EXCLUDED.year, {CANDIDATES_TABLE}.year),
                venue = COALESCE(EXCLUDED.venue, {CANDIDATES_TABLE}.venue),
                work_type = COALESCE(EXCLUDED.work_type, {CANDIDATES_TABLE}.work_type),
                abstract = COALESCE(EXCLUDED.abstract, {CANDIDATES_TABLE}.abstract),
                found_by = ARRAY(SELECT DISTINCT unnest({CANDIDATES_TABLE}.found_by || EXCLUDED.found_by)),
                evidence = {CANDIDATES_TABLE}.evidence || EXCLUDED.evidence,
                llm_verdict = EXCLUDED.llm_verdict, llm_note = EXCLUDED.llm_note,
                is_llm_choice = EXCLUDED.is_llm_choice, updated_at = now()
            """,
            # SQL NULL, not JSON null, when the search has no authors: COALESCE
            # then keeps the authors an earlier search saved.
            (source, dataset_id, cand["doi"], cand.get("title"),
             Json(cand["authors"]) if cand.get("authors") else None,
             cand.get("year"), cand.get("venue"), cand.get("type"), cand.get("abstract"),
             list(cand["found_by"]), Json(cand.get("evidence") or {}), cand.get("llm_verdict"),
             cand.get("llm_note"), bool(cand.get("is_llm_choice"))),
        )
    cursor.execute(
        f"SELECT review_call FROM {CANDIDATES_TABLE} WHERE source = %s AND dataset_id = %s",
        (source, dataset_id),
    )
    calls = [r[0] for r in cursor.fetchall()]
    status = _status_after_search(calls, status, previous_status)
    if status == STATUS_NO_CANDIDATES and calls:
        # The search found nothing, but a kept paper is still waiting for a call.
        status = STATUS_NONE_CHOSEN
    cursor.execute(
        f"""
        INSERT INTO {REVIEWS_TABLE}
            (source, dataset_id, status, choice_doi, confidence, reasoning, model, reasoning_effort,
             prompt_version, cost_usd, usage, memory, warnings, error, error_kind, dataset_updated_at,
             run_id, searched_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NULL, NULL, %s, %s, now())
        ON CONFLICT (source, dataset_id) DO UPDATE SET
            status = EXCLUDED.status, choice_doi = EXCLUDED.choice_doi, confidence = EXCLUDED.confidence,
            reasoning = EXCLUDED.reasoning, model = EXCLUDED.model, reasoning_effort = EXCLUDED.reasoning_effort,
            prompt_version = EXCLUDED.prompt_version, cost_usd = EXCLUDED.cost_usd, usage = EXCLUDED.usage,
            memory = EXCLUDED.memory, warnings = EXCLUDED.warnings, error = NULL, error_kind = NULL,
            dataset_updated_at = EXCLUDED.dataset_updated_at, run_id = EXCLUDED.run_id,
            searched_at = EXCLUDED.searched_at, updated_at = now()
        """,
        (source, dataset_id, status, result.get("choice_doi"), result.get("confidence"), result.get("reasoning"),
         model, reasoning_effort, prompt_version, result.get("cost_usd") or 0, Json(result.get("usage")),
         Json(_memory_record(result.get("memory"))), Json(result.get("warnings") or []),
         dataset_updated_at, run_id),
    )


def _status_after_search(calls: Iterable[Optional[str]], search_status: str, previous_status: Optional[str]) -> str:
    """
    A dataset's status once a search is saved, from the calls on its papers
    (None = not called). Same rules as the review tab
    (api/primary_paper_review.review_status):

    * a paper called primary: confirmed;
    * else a paper called unsure: unsure;
    * else no paper left uncalled: rejected, when there are papers or a person
      had already said the dataset has no primary paper;
    * else what the search said, so a paper nobody has called is looked at.
    """
    calls = list(calls)
    if CALL_PRIMARY in calls:
        return STATUS_CONFIRMED
    if CALL_UNSURE in calls:
        return STATUS_UNSURE
    if all(calls) and (calls or previous_status == STATUS_REJECTED):
        return STATUS_REJECTED
    return search_status


def _memory_record(memory: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """What the from-memory question said and how its check came out (no usage blob)."""
    if not memory:
        return None
    return {k: memory.get(k) for k in ("outcome", "answer", "error", "error_kind")}


def record_run(cursor, run: Dict[str, Any]) -> None:
    cursor.execute(
        f"""
        INSERT INTO {RUNS_TABLE} (run_id, started_at, finished_at, archives, model, prompt_version, datasets,
                                  by_status, cost_usd, telemetry, failed_batches)
        VALUES (%(run_id)s, %(started_at)s, now(), %(archives)s, %(model)s, %(prompt_version)s, %(datasets)s,
                %(by_status)s, %(cost_usd)s, %(telemetry)s, %(failed_batches)s)
        ON CONFLICT (run_id) DO UPDATE SET finished_at = now(), datasets = EXCLUDED.datasets,
            by_status = EXCLUDED.by_status, cost_usd = EXCLUDED.cost_usd, telemetry = EXCLUDED.telemetry,
            failed_batches = EXCLUDED.failed_batches
        """,
        {**run, "by_status": Json(run.get("by_status") or {}), "telemetry": Json(run.get("telemetry") or {})},
    )


# ───────────────────── Confirmations into the mapping ─────────────────────


def _review_tables_exist(cursor) -> bool:
    cursor.execute("SELECT to_regclass(%s) IS NOT NULL AND to_regclass(%s) IS NOT NULL",
                   (f"public.{REVIEWS_TABLE}", f"public.{CANDIDATES_TABLE}"))
    row = cursor.fetchone()
    return bool(row and row[0])


def reviewed_paper_calls(cursor, source: str, dataset_ids: Sequence[str]) -> Dict[str, Dict[str, set]]:
    """
    A person's calls per dataset, for the resolver:
    {dataset_id: {"primary": {doi}, "not_primary": {doi}, "unsure": {doi}}}.
    Uncalled papers are left out. Empty when the review tables don't exist.
    """
    if not dataset_ids or not _review_tables_exist(cursor):
        return {}
    cursor.execute(
        f"""
        SELECT dataset_id, lower(doi), review_call FROM {CANDIDATES_TABLE}
        WHERE source = %s AND dataset_id = ANY(%s) AND review_call = ANY(%s)
        """,
        (source, list(dataset_ids), list(REVIEW_CALLS_ALLOWED)),
    )
    out: Dict[str, Dict[str, set]] = {}
    for ds, doi, call in cursor.fetchall():
        out.setdefault(str(ds), {c: set() for c in REVIEW_CALLS_ALLOWED})[call].add(doi)
    return out


def datasets_to_apply(cursor, source: str) -> List[Dict[str, Any]]:
    """
    Confirmed datasets whose confirmed paper is not in the paper map yet and
    that were confirmed since they were last applied. Each: dataset_id, the
    missing DOIs and who confirmed them.
    """
    if not _review_tables_exist(cursor):
        return []
    _, map_table, id_col = SOURCE_TABLES[source]
    cursor.execute("SELECT to_regclass(%s) IS NOT NULL", (f"public.{map_table}",))
    map_exists = bool(cursor.fetchone()[0])
    in_map = (f"EXISTS (SELECT 1 FROM {map_table} m WHERE m.{id_col} = c.dataset_id "
              f"AND lower(m.paper_doi) = lower(c.doi))") if map_exists else "FALSE"
    cursor.execute(
        f"""
        SELECT r.dataset_id, array_agg(lower(c.doi) ORDER BY lower(c.doi)) AS dois,
               array_agg(DISTINCT c.reviewed_by) AS reviewers
        FROM {REVIEWS_TABLE} r
        JOIN {CANDIDATES_TABLE} c ON c.source = r.source AND c.dataset_id = r.dataset_id
        WHERE r.source = %s AND r.status = %s AND c.review_call = %s AND NOT {in_map}
          AND (r.applied_at IS NULL OR r.applied_at < COALESCE(r.reviewed_at, r.updated_at))
        GROUP BY r.dataset_id
        ORDER BY r.dataset_id
        """,
        (source, STATUS_CONFIRMED, CALL_PRIMARY),
    )
    return [{"dataset_id": ds, "dois": list(dois), "reviewers": [r for r in reviewers if r]}
            for ds, dois, reviewers in cursor.fetchall()]


def unmapped_confirmations(cursor, source: str, dataset_ids: Sequence[str]) -> Dict[str, List[str]]:
    """
    After a mapping run: {dataset_id: [doi]} for the confirmed papers of these
    datasets that are still missing from the paper map and that a later run
    could add (the archive's API failed, the run stopped early). Papers the
    resolver refuses for good are left out: its exclusion list, and anything
    it cannot read as a DOI.
    """
    if not dataset_ids or not _review_tables_exist(cursor):
        return {}
    from utils.paper_resolution import EXCLUDED_PRIMARY_PAPERS  # heavier import; only needed here

    _, map_table, id_col = SOURCE_TABLES[source]
    mapped: Dict[str, set] = {}
    cursor.execute("SELECT to_regclass(%s) IS NOT NULL", (f"public.{map_table}",))
    if cursor.fetchone()[0]:
        cursor.execute(f"SELECT {id_col}::text, lower(paper_doi) FROM {map_table} WHERE {id_col}::text = ANY(%s)",
                       (list(dataset_ids),))
        for ds, doi in cursor.fetchall():
            mapped.setdefault(ds, set()).add(doi)
    cursor.execute(
        f"""
        SELECT r.dataset_id, lower(c.doi)
        FROM {REVIEWS_TABLE} r
        JOIN {CANDIDATES_TABLE} c ON c.source = r.source AND c.dataset_id = r.dataset_id
        WHERE r.source = %s AND r.dataset_id = ANY(%s) AND r.status = %s AND c.review_call = %s
        ORDER BY r.dataset_id, lower(c.doi)
        """,
        (source, list(dataset_ids), STATUS_CONFIRMED, CALL_PRIMARY),
    )
    out: Dict[str, List[str]] = {}
    for ds, doi in cursor.fetchall():
        readable = (normalize_doi(doi) or "").lower()
        refused = {d.lower() for d in EXCLUDED_PRIMARY_PAPERS.get(ds, {})} if source == "DANDI" else set()
        if not readable or readable in refused:
            continue
        if {doi, readable} & mapped.get(ds, set()):
            continue
        out.setdefault(ds, []).append(doi)
    return out


def count_apply_attempt(cursor, source: str, dataset_ids: Sequence[str]) -> List[str]:
    """
    Count one more apply run that left these datasets' confirmed paper
    unmapped. Returns the datasets that have now used up MAX_APPLY_ATTEMPTS;
    the caller marks those applied so they stop being retried.
    """
    if not dataset_ids:
        return []
    cursor.execute(
        f"UPDATE {REVIEWS_TABLE} SET apply_attempts = apply_attempts + 1 "
        "WHERE source = %s AND dataset_id = ANY(%s) RETURNING dataset_id, apply_attempts",
        (source, list(dataset_ids)),
    )
    return sorted(ds for ds, attempts in cursor.fetchall() if attempts >= MAX_APPLY_ATTEMPTS)


def mark_applied(cursor, source: str, dataset_ids: Sequence[str], run_id: str, applied_at: Any = None) -> int:
    """
    Stamp these datasets as applied. ``applied_at`` is when the run chose its
    datasets (default: now). A call made after that moment is newer than the
    stamp, so ``datasets_to_apply`` picks the dataset up again.
    """
    if not dataset_ids:
        return 0
    cursor.execute(
        f"UPDATE {REVIEWS_TABLE} SET applied_at = COALESCE(%s::timestamptz, now()), applied_run_id = %s, "
        "apply_attempts = 0 WHERE source = %s AND dataset_id = ANY(%s)",
        (applied_at, run_id, source, list(dataset_ids)),
    )
    return cursor.rowcount


# ───────────────────── Papers a review no longer confirms ─────────────────────


def _review_sources() -> tuple:
    """doi_source of a map row that is there only because a review confirmed the paper."""
    from utils.paper_resolution import CONFIRMED_SOURCE, REVIEW_TAB_SOURCE  # heavier import; only needed here
    return (CONFIRMED_SOURCE, REVIEW_TAB_SOURCE)


def _resolver_keeps(dataset_id: str, calls: Dict[str, set]) -> set:
    """
    The DOIs (lowercase) the DANDI resolver still takes from the reviews of a
    dataset: the find_reuse review file's, unless the review tab calls the
    paper not_primary or unsure, and the review tab's primary calls. The same
    rule as utils/paper_resolution.resolve_papers_for_dandiset.
    """
    from utils.paper_resolution import CONFIRMED_PRIMARY_PAPERS  # heavier import; only needed here

    rejected = {d.lower() for call in (CALL_NOT_PRIMARY, CALL_UNSURE) for d in calls.get(call, ())}
    kept = set()
    for doi in list(CONFIRMED_PRIMARY_PAPERS.get(dataset_id, {})) + sorted(calls.get(CALL_PRIMARY, ())):
        doi = (normalize_doi(doi) or "").lower()
        if doi and doi not in rejected:
            kept.add(doi)
    return kept


def papers_to_unmap(cursor, source: str) -> List[Dict[str, Any]]:
    """
    Papers that are in the paper map only because a review confirmed them
    (doi_source find_reuse_review or primary_paper_review) and that the
    reviews no longer confirm: the paper was called not primary or unsure, or
    its primary call was cleared. Each: dataset_id, doi, doi_source and the
    call as it stands (review_call, called_by, called_at, call_note; all None
    when the paper has no call).

    A paper the archive's own metadata names is never listed, and neither is
    a dataset that has no review row. DANDI only: the other archives' maps
    hold no review-sourced papers.
    """
    if source != "DANDI" or not _review_tables_exist(cursor):
        return []
    _, map_table, id_col = SOURCE_TABLES[source]
    if "doi_source" not in {c.lower() for c in _existing_columns(cursor, map_table)}:
        return []
    cursor.execute(
        f"""
        SELECT m.{id_col}::text, m.paper_doi, m.doi_source
        FROM {map_table} m
        JOIN {REVIEWS_TABLE} r ON r.source = %s AND r.dataset_id = m.{id_col}::text
        WHERE m.doi_source = ANY(%s)
        ORDER BY 1, 2
        """,
        (source, list(_review_sources())),
    )
    mapped = cursor.fetchall()
    if not mapped:
        return []
    datasets = sorted({ds for ds, _doi, _src in mapped})
    calls = reviewed_paper_calls(cursor, source, datasets)
    cursor.execute(
        f"""
        SELECT dataset_id, lower(doi), review_call, reviewed_by, reviewed_at, review_note
        FROM {CANDIDATES_TABLE} WHERE source = %s AND dataset_id = ANY(%s)
        """,
        (source, datasets),
    )
    exact: Dict[tuple, Dict[str, Any]] = {}
    readable: Dict[tuple, Dict[str, Any]] = {}
    for ds, doi, call, who, when, note in cursor.fetchall():
        record = {"review_call": call, "called_by": who, "called_at": when, "call_note": note}
        exact[(ds, doi)] = record
        readable.setdefault((ds, (normalize_doi(doi) or doi).lower()), record)
    out = []
    for ds, doi, doi_source in mapped:
        key = (ds, (doi or "").lower())
        if key[1] in _resolver_keeps(ds, calls.get(ds, {})):
            continue
        record = exact.get(key) or readable.get(key) or {}
        out.append({"dataset_id": ds, "doi": doi, "doi_source": doi_source,
                    **{k: record.get(k) for k in ("review_call", "called_by", "called_at", "call_note")}})
    return out


def unmap_papers(cursor, source: str, papers: Sequence[Dict[str, Any]], run_id: Optional[str]) -> List[Dict[str, Any]]:
    """
    Take these papers (rows of ``papers_to_unmap``) off the site: delete each
    one's mapping, its citation links and their reuse labels, and write a row
    to ``primary_paper_removals``. The candidate row and its call stay, so the
    paper is never proposed again. A dataset left with no paper goes back to
    unmapped for the next mapping run to settle. Returns the papers with the
    rows deleted (``citations``, ``classifications``).
    """
    if not papers or source != "DANDI":
        return []
    from utils.dandi_primary_fix import delete_pairs, reset_paper_counts  # heavier import; only needed here

    deleted = delete_pairs(cursor, [(p["dataset_id"], p["doi"]) for p in papers])
    removed = []
    for p in papers:
        counts = deleted[(p["dataset_id"], p["doi"])]
        cursor.execute(
            f"""
            INSERT INTO {REMOVALS_TABLE} (source, dataset_id, doi, doi_source, review_call, called_by, called_at,
                                          call_note, citations, classifications, run_id)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (source, p["dataset_id"], p["doi"], p.get("doi_source"), p.get("review_call"), p.get("called_by"),
             p.get("called_at"), p.get("call_note"), counts["citations"], counts["classifications"], run_id),
        )
        removed.append({**p, "citations": counts["citations"], "classifications": counts["classifications"]})
    reset_paper_counts(cursor, {p["dataset_id"] for p in papers})
    return removed
