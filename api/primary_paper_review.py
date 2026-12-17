"""
Reviewer-only endpoints for the primary-paper review tab.

The weekly ``primary_paper_search`` DAG writes one row per dataset to
``primary_paper_reviews`` and the papers it weighed to
``primary_paper_candidates`` (airflow/dags/utils/primary_paper_reviews.py owns
the schema). Here a signed-in reviewer reads them and records a call per
paper: primary, not_primary or unsure. A confirmed paper is picked up by the
``primary_paper_apply`` DAG, which maps the dataset again so the paper and its
citations land in the paper-mapping tables. The same DAG takes a paper off
the site once its call is no longer primary and logs it in
``primary_paper_removals``; the list's ``call`` filter and each candidate's
``removed_at`` show those.

Every endpoint needs an allowlisted GitHub sign-in (auth.require_reviewer).
"""

from __future__ import annotations

import json
import logging
import re
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Callable, Dict, Iterable, List, Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from psycopg.rows import dict_row
from pydantic import BaseModel, Field

from auth import Reviewer, require_reviewer

logger = logging.getLogger(__name__)

REVIEWS_TABLE = "primary_paper_reviews"
CANDIDATES_TABLE = "primary_paper_candidates"
REMOVALS_TABLE = "primary_paper_removals"

# Same names as airflow/dags/utils/primary_paper_reviews.py.
CALL_PRIMARY, CALL_NOT_PRIMARY, CALL_UNSURE = "primary", "not_primary", "unsure"
CALLS = (CALL_PRIMARY, CALL_NOT_PRIMARY, CALL_UNSURE)
STATUS_PROPOSED, STATUS_NONE_CHOSEN = "proposed", "none_chosen"
STATUS_CONFIRMED, STATUS_REJECTED, STATUS_UNSURE = "confirmed", "rejected", "unsure"
STATUS_ORDER = ["proposed", "none_chosen", "no_candidates", "error", "unsure", "confirmed", "rejected"]
FOUND_BY_REVIEWER = "reviewer_added"

# Per-archive dataset table (airflow/dags/utils/dataset_status.py SOURCE_TABLES).
DATASET_TABLES = {
    "DANDI": "dandi_dataset",
    "OpenNeuro": "openneuro_dataset",
    "CRCNS": "crcns_dataset",
    "SPARC": "sparc_dataset",
}

DOI_RE = re.compile(r"^10\.\d{4,9}/\S+$")
OPENALEX_TIMEOUT = 10

# Set by main.py: a context manager that yields a psycopg connection.
connect: Optional[Callable[[], Any]] = None

router = APIRouter(prefix="/api/reviews/primary-papers", tags=["primary-paper-review"])


# ───────────────────────── Helpers ─────────────────────────


def normalize_doi(value: Optional[str]) -> Optional[str]:
    """A bare lowercase DOI from a DOI, doi: prefix or doi.org URL; None if it isn't one."""
    if not value:
        return None
    doi = value.strip()
    doi = re.sub(r"^(?:https?://)?(?:dx\.)?doi\.org/", "", doi, flags=re.I)
    doi = re.sub(r"^doi:\s*", "", doi, flags=re.I)
    doi = urllib.parse.unquote(doi).strip().rstrip(".").lower()
    return doi if DOI_RE.match(doi) else None


def review_status(calls: Iterable[Optional[str]], search_status: str) -> str:
    """
    The dataset's status from the calls on its papers.

    Any paper called primary confirms the dataset. Otherwise any unsure call
    makes it unsure. It is rejected only once every paper is called
    not_primary. With papers still uncalled, it keeps its search status.
    """
    calls = list(calls)
    made = [c for c in calls if c]
    if CALL_PRIMARY in made:
        return STATUS_CONFIRMED
    if CALL_UNSURE in made:
        return STATUS_UNSURE
    if calls and len(made) == len(calls):
        return STATUS_REJECTED
    return search_status


def unsure_blocks_message(papers: List[Dict[str, Any]]) -> str:
    """Why "no primary paper" is refused: the papers still called unsure, by title (DOI when there is none)."""
    def name(p: Dict[str, Any]) -> str:
        text = " ".join(str(p.get("title") or p.get("doi") or "a paper").split())
        return text if len(text) <= 90 else text[:89].rstrip() + "…"

    shown = "; ".join(f"“{name(p)}”" for p in papers[:3])
    more = f" and {len(papers) - 3} more" if len(papers) > 3 else ""
    one = len(papers) == 1
    return (f"{'A paper is' if one else f'{len(papers)} papers are'} still marked unsure: {shown}{more}. "
            f"Call {'it' if one else 'each'} primary or not primary, or clear the call, first.")


def _search_status(row: Dict[str, Any]) -> str:
    """What the search said, for a dataset whose calls were cleared."""
    if row.get("status") in (STATUS_PROPOSED, STATUS_NONE_CHOSEN, "no_candidates", "error"):
        return row["status"]
    return STATUS_PROPOSED if row.get("choice_doi") else STATUS_NONE_CHOSEN


# Contributor roles that are organisations' parts, not people who did the work.
_NON_PERSON_ROLES = {"dcite:Funder", "dcite:Sponsor", "dcite:Affiliation"}
_LEAD_ROLES = {"dcite:Author", "dcite:ContactPerson"}


def dataset_people(contributors: Any) -> List[str]:
    """
    The people among a dataset's contributors: authors and contacts first,
    then everyone else, leaving out funders, sponsors and affiliations (the
    same order the search uses: utils/primary_paper_search.author_names).
    """
    lead: List[str] = []
    rest: List[str] = []
    for c in contributors if isinstance(contributors, list) else []:
        if not isinstance(c, dict) or not c.get("name"):
            continue
        roles = set(c.get("roles") or [])
        if roles and roles <= _NON_PERSON_ROLES:
            continue
        name = str(c["name"]).strip()
        if name in lead or name in rest:
            continue
        (lead if roles & _LEAD_ROLES else rest).append(name)
    return lead + rest


def _source(source: str) -> str:
    if source not in DATASET_TABLES:
        raise HTTPException(status_code=400, detail=f"Unknown archive {source!r}")
    return source


def _tables_exist(cursor) -> bool:
    cursor.execute(
        "SELECT to_regclass(%s) IS NOT NULL AS r, to_regclass(%s) IS NOT NULL AS c",
        (f"public.{REVIEWS_TABLE}", f"public.{CANDIDATES_TABLE}"),
    )
    row = cursor.fetchone()
    return bool(row and row["r"] and row["c"])


def _removals_exist(cursor) -> bool:
    """The removal log is created by the next primary_paper_apply run after a deploy."""
    cursor.execute("SELECT to_regclass(%s) IS NOT NULL AS ok", (f"public.{REMOVALS_TABLE}",))
    row = cursor.fetchone()
    return bool(row and row["ok"])


def _dataset_table(cursor, source: str) -> Optional[str]:
    table = DATASET_TABLES[source]
    cursor.execute("SELECT to_regclass(%s) IS NOT NULL AS ok", (f"public.{table}",))
    row = cursor.fetchone()
    return table if row and row["ok"] else None


def _jsonable(row: Dict[str, Any]) -> Dict[str, Any]:
    out = {}
    for k, v in row.items():
        if hasattr(v, "isoformat"):
            v = v.isoformat()
        elif v.__class__.__name__ == "Decimal":
            v = float(v)
        out[k] = v
    return out


def _conn():
    if connect is None:  # pragma: no cover - wired in main.py
        raise HTTPException(status_code=500, detail="Database is not configured")
    return connect()


# ───────────────────────── Reads ─────────────────────────


# ORDER BY per sort key; each ends on the dataset id so pages are stable.
SORTS = {
    "status": "array_position(%(order)s::text[], r.status) NULLS LAST, r.searched_at DESC NULLS LAST, r.dataset_id",
    "confidence": "r.confidence DESC NULLS LAST, r.dataset_id",
    "reviewed": "r.reviewed_at DESC NULLS LAST, r.dataset_id",
    "dataset": "r.dataset_id, r.source",
}


@router.get("")
def list_reviews(
    source: str = Query("DANDI", description="An archive, or 'all'"),
    status: Optional[str] = Query(None, description="Comma-separated statuses"),
    call: Optional[str] = Query(None, description="Only datasets with a paper called this: "
                                                  "primary | not_primary | unsure"),
    search: Optional[str] = Query(None),
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
    sort: str = Query("status", description="status | confidence | reviewed | dataset"),
    reviewer: Reviewer = Depends(require_reviewer),
) -> Dict[str, Any]:
    sources = list(DATASET_TABLES) if source.lower() == "all" else [_source(source)]
    if sort not in SORTS:
        raise HTTPException(status_code=422, detail=f"sort must be one of {', '.join(SORTS)}")
    statuses = [s.strip() for s in (status or "").split(",") if s.strip()]
    if call is not None and call not in CALLS:
        raise HTTPException(status_code=422, detail=f"call must be one of {', '.join(CALLS)}")
    with _conn() as conn, conn.cursor(row_factory=dict_row) as cursor:
        if not _tables_exist(cursor):
            return {"tables_missing": True, "counts": {}, "call_counts": {}, "archive_counts": {}, "total": 0,
                    "items": []}
        # The archives' dataset rows, for titles and search, as one (source, dataset_id, j) set.
        parts = []
        for src in sources:
            table = _dataset_table(cursor, src)
            if table:
                parts.append(f"SELECT '{src}'::text AS source, t.dataset_id::text AS dataset_id, to_jsonb(t) AS j "
                             f"FROM {table} t")
        ds_join = (f"LEFT JOIN ({' UNION ALL '.join(parts)}) ds "
                   f"ON ds.source = r.source AND ds.dataset_id = r.dataset_id") if parts else ""
        ds_json = "ds.j" if parts else "'{}'::jsonb"
        # Imported calls (find_reuse's review) have no title: fall back to the papers table.
        cursor.execute("SELECT to_regclass('public.papers') IS NOT NULL AS ok")
        papers_title = ("(SELECT p.title FROM papers p WHERE lower(p.paper_doi) = lower(c.doi) LIMIT 1)"
                        if cursor.fetchone()["ok"] else "NULL")

        cursor.execute(f"SELECT status, COUNT(*)::int AS n FROM {REVIEWS_TABLE} WHERE source = ANY(%s) GROUP BY status",
                       (sources,))
        counts = {row["status"]: row["n"] for row in cursor.fetchall()}
        # Datasets with at least one paper called primary / not_primary / unsure.
        cursor.execute(
            f"""
            SELECT review_call, COUNT(DISTINCT (source, dataset_id))::int AS n FROM {CANDIDATES_TABLE}
            WHERE source = ANY(%s) AND review_call IS NOT NULL GROUP BY review_call
            """,
            (sources,),
        )
        call_counts = {row["review_call"]: row["n"] for row in cursor.fetchall()}
        cursor.execute(f"SELECT source, COUNT(*)::int AS n FROM {REVIEWS_TABLE} GROUP BY source")
        archive_counts = {src: 0 for src in DATASET_TABLES}
        archive_counts.update({row["source"]: row["n"] for row in cursor.fetchall()})

        where = ["r.source = ANY(%(sources)s)"]
        params: Dict[str, Any] = {"sources": sources, "limit": limit, "offset": offset, "order": STATUS_ORDER}
        if statuses:
            where.append("r.status = ANY(%(statuses)s)")
            params["statuses"] = statuses
        # With a call filter each row also says which paper got that call (the
        # latest one), who made it and when, how many papers have it, and how
        # many of those primary_paper_apply has taken off the site.
        called_cols = ("NULL::text AS called_doi, NULL::text AS called_title, NULL::text AS called_by, "
                       "NULL::timestamptz AS called_at, NULL::int AS called_papers, NULL::int AS called_removed")
        called_join = ""
        if call:
            where.append(f"EXISTS (SELECT 1 FROM {CANDIDATES_TABLE} k WHERE k.source = r.source "
                         f"AND k.dataset_id = r.dataset_id AND k.review_call = %(call)s)")
            params["call"] = call
            removed = (f"(SELECT COUNT(DISTINCT lower(x.doi))::int FROM {REMOVALS_TABLE} x "
                       f"JOIN {CANDIDATES_TABLE} k ON k.source = x.source AND k.dataset_id = x.dataset_id "
                       f"AND lower(k.doi) = lower(x.doi) AND k.review_call = %(call)s "
                       f"WHERE x.source = r.source AND x.dataset_id = r.dataset_id)"
                       if _removals_exist(cursor) else "0")
            called_cols = (f"cl.doi AS called_doi, cl.title AS called_title, cl.reviewed_by AS called_by, "
                           f"cl.reviewed_at AS called_at, cl.n AS called_papers, {removed} AS called_removed")
            called_join = f"""
            LEFT JOIN LATERAL (
                SELECT c.doi, COALESCE(c.title, {papers_title}) AS title, c.reviewed_by, c.reviewed_at,
                       COUNT(*) OVER ()::int AS n
                FROM {CANDIDATES_TABLE} c
                WHERE c.source = r.source AND c.dataset_id = r.dataset_id AND c.review_call = %(call)s
                ORDER BY c.reviewed_at DESC NULLS LAST, c.doi LIMIT 1
            ) cl ON TRUE"""
        if search and search.strip():
            where.append(f"(r.dataset_id ILIKE %(q)s OR {ds_json}->>'title' ILIKE %(q)s "
                         f"OR EXISTS (SELECT 1 FROM {CANDIDATES_TABLE} q WHERE q.source = r.source "
                         f"AND q.dataset_id = r.dataset_id AND (q.doi ILIKE %(q)s OR q.title ILIKE %(q)s)))")
            params["q"] = f"%{search.strip()}%"
        where_sql = " AND ".join(where)

        cursor.execute(f"SELECT COUNT(*)::int AS n FROM {REVIEWS_TABLE} r {ds_join} WHERE {where_sql}", params)
        total = cursor.fetchone()["n"]

        cursor.execute(
            f"""
            SELECT r.source, r.dataset_id, r.status, r.choice_doi, r.confidence, r.searched_at, r.reviewed_by, r.reviewed_at,
                   {ds_json}->>'title' AS dataset_title,
                   ch.title AS choice_title, ch.year AS choice_year, ch.found_by AS choice_found_by,
                   (SELECT COUNT(*)::int FROM {CANDIDATES_TABLE} c
                     WHERE c.source = r.source AND c.dataset_id = r.dataset_id) AS candidates,
                   (SELECT c.doi FROM {CANDIDATES_TABLE} c
                     WHERE c.source = r.source AND c.dataset_id = r.dataset_id AND c.review_call = 'primary'
                     ORDER BY c.reviewed_at DESC NULLS LAST LIMIT 1) AS confirmed_doi,
                   (SELECT COALESCE(c.title, {papers_title}) FROM {CANDIDATES_TABLE} c
                     WHERE c.source = r.source AND c.dataset_id = r.dataset_id AND c.review_call = 'primary'
                     ORDER BY c.reviewed_at DESC NULLS LAST LIMIT 1) AS confirmed_title,
                   {called_cols}
            FROM {REVIEWS_TABLE} r
            {ds_join}
            {called_join}
            LEFT JOIN {CANDIDATES_TABLE} ch
              ON ch.source = r.source AND ch.dataset_id = r.dataset_id AND lower(ch.doi) = lower(r.choice_doi)
            WHERE {where_sql}
            ORDER BY {SORTS[sort]}
            LIMIT %(limit)s OFFSET %(offset)s
            """,
            params,
        )
        items = [_jsonable(row) for row in cursor.fetchall()]
    return {"tables_missing": False, "counts": counts, "call_counts": call_counts, "archive_counts": archive_counts,
            "total": total, "items": items}


def _detail(cursor, source: str, dataset_id: str) -> Dict[str, Any]:
    cursor.execute(f"SELECT * FROM {REVIEWS_TABLE} WHERE source = %s AND dataset_id = %s", (source, dataset_id))
    review = cursor.fetchone()
    if not review:
        raise HTTPException(status_code=404, detail=f"No review for {source} {dataset_id}")
    dataset: Dict[str, Any] = {}
    table = _dataset_table(cursor, source)
    if table:
        cursor.execute(f"SELECT to_jsonb(d) AS d FROM {table} d WHERE d.dataset_id = %s", (dataset_id,))
        row = cursor.fetchone()
        d = (row or {}).get("d") or {}
        dataset = {k: d.get(k) for k in ("title", "url", "description", "created_at", "version",
                                         "dataset_status")}
        dataset["authors"] = dataset_people(d.get("contributors")) or d.get("authors") or []
    cursor.execute(
        f"""
        SELECT id, doi, title, authors, year, venue, work_type, abstract, found_by, evidence,
               llm_verdict, llm_note, is_llm_choice, review_call, reviewed_by, reviewed_at, review_note
        FROM {CANDIDATES_TABLE}
        WHERE source = %s AND dataset_id = %s
        ORDER BY is_llm_choice DESC, (llm_verdict = 'primary') DESC NULLS LAST,
                 (review_call IS NULL) DESC, year NULLS LAST, doi
        """,
        (source, dataset_id),
    )
    candidates = [_jsonable(c) for c in cursor.fetchall()]
    # When primary_paper_apply took a paper off the site. A paper called
    # primary again is back on it (or will be), so its old removal is not shown.
    removed_at: Dict[str, Any] = {}
    if _removals_exist(cursor):
        cursor.execute(
            f"SELECT lower(doi) AS doi, max(removed_at) AS removed_at FROM {REMOVALS_TABLE} "
            "WHERE source = %s AND dataset_id = %s GROUP BY lower(doi)",
            (source, dataset_id),
        )
        removed_at = {r["doi"]: r["removed_at"].isoformat() for r in cursor.fetchall()}
    for c in candidates:
        c["removed_at"] = None if c["review_call"] == CALL_PRIMARY else removed_at.get(c["doi"].lower())
    review = _jsonable(review)
    for k in ("usage", "telemetry"):
        review.pop(k, None)
    return {"source": source, "dataset_id": dataset_id, "dataset": _jsonable(dataset),
            "review": review, "candidates": candidates}


@router.get("/{source}/{dataset_id}")
def get_review(source: str, dataset_id: str, reviewer: Reviewer = Depends(require_reviewer)) -> Dict[str, Any]:
    source = _source(source)
    with _conn() as conn, conn.cursor(row_factory=dict_row) as cursor:
        if not _tables_exist(cursor):
            raise HTTPException(status_code=404, detail="The review tables do not exist yet")
        return _detail(cursor, source, dataset_id)


# ───────────────────────── Writes ─────────────────────────


class CallBody(BaseModel):
    doi: str
    call: Optional[str] = Field(None, description="primary, not_primary, unsure, or null to clear")
    note: Optional[str] = Field(None, max_length=2000)


class AddPaperBody(BaseModel):
    doi: str
    note: Optional[str] = Field(None, max_length=2000)


class NoPaperBody(BaseModel):
    note: Optional[str] = Field(None, max_length=2000)


def _refresh_status(cursor, source: str, dataset_id: str, reviewer: Reviewer) -> str:
    cursor.execute(f"SELECT status, choice_doi FROM {REVIEWS_TABLE} WHERE source = %s AND dataset_id = %s "
                   "FOR UPDATE", (source, dataset_id))
    row = cursor.fetchone()
    cursor.execute(f"SELECT review_call FROM {CANDIDATES_TABLE} WHERE source = %s AND dataset_id = %s",
                   (source, dataset_id))
    calls = [r["review_call"] for r in cursor.fetchall()]
    status = review_status(calls, _search_status(row))
    human = status in (STATUS_CONFIRMED, STATUS_REJECTED, STATUS_UNSURE)
    cursor.execute(
        f"""
        UPDATE {REVIEWS_TABLE}
        SET status = %s, reviewed_by = %s, reviewed_at = CASE WHEN %s THEN now() ELSE NULL END, updated_at = now()
        WHERE source = %s AND dataset_id = %s
        """,
        (status, reviewer.login if human else None, human, source, dataset_id),
    )
    return status


def _lock_review(cursor, source: str, dataset_id: str) -> None:
    if not _tables_exist(cursor):
        raise HTTPException(status_code=404, detail="The review tables do not exist yet")
    cursor.execute(f"SELECT 1 FROM {REVIEWS_TABLE} WHERE source = %s AND dataset_id = %s FOR UPDATE",
                   (source, dataset_id))
    if not cursor.fetchone():
        raise HTTPException(status_code=404, detail=f"No review for {source} {dataset_id}")


@router.post("/{source}/{dataset_id}/calls")
def set_call(source: str, dataset_id: str, body: CallBody,
             reviewer: Reviewer = Depends(require_reviewer)) -> Dict[str, Any]:
    source = _source(source)
    doi = normalize_doi(body.doi)
    if not doi:
        raise HTTPException(status_code=400, detail="Not a DOI")
    if body.call is not None and body.call not in CALLS:
        raise HTTPException(status_code=400, detail=f"call must be one of {', '.join(CALLS)} or null")
    note = (body.note or "").strip() or None
    with _conn() as conn, conn.cursor(row_factory=dict_row) as cursor:
        _lock_review(cursor, source, dataset_id)
        cursor.execute(
            f"""
            UPDATE {CANDIDATES_TABLE}
            SET review_call = %(call)s,
                reviewed_by = CASE WHEN %(call)s::text IS NULL THEN NULL ELSE %(who)s END,
                reviewed_at = CASE WHEN %(call)s::text IS NULL THEN NULL ELSE now() END,
                review_note = %(note)s, updated_at = now()
            WHERE source = %(source)s AND dataset_id = %(ds)s AND lower(doi) = %(doi)s
            """,
            {"call": body.call, "who": reviewer.login, "note": note, "source": source, "ds": dataset_id, "doi": doi},
        )
        if cursor.rowcount == 0:
            raise HTTPException(status_code=404, detail=f"{doi} is not a candidate for {dataset_id}")
        _refresh_status(cursor, source, dataset_id, reviewer)
        conn.commit()
        logger.info("Review call by %s: %s %s %s -> %s", reviewer.login, source, dataset_id, doi, body.call)
        return _detail(cursor, source, dataset_id)


def fetch_openalex_work(doi: str) -> Dict[str, Any]:
    """Title, authors, year, venue and type from OpenAlex; {} if it can't say."""
    url = "https://api.openalex.org/works/" + urllib.parse.quote(f"https://doi.org/{doi}", safe=":/")
    req = urllib.request.Request(url, headers={"Accept": "application/json", "User-Agent": "NeuroD3-review"})
    try:
        with urllib.request.urlopen(req, timeout=OPENALEX_TIMEOUT) as resp:  # noqa: S310 (fixed host)
            work = json.loads(resp.read().decode("utf-8"))
    except (urllib.error.URLError, TimeoutError, ValueError) as e:
        logger.info("OpenAlex lookup for %s failed: %s", doi, e)
        return {}
    authors = [((a.get("author") or {}).get("display_name")) for a in (work.get("authorships") or [])]
    venue = ((work.get("primary_location") or {}).get("source") or {}).get("display_name")
    return {
        "title": work.get("title") or work.get("display_name"),
        "authors": [a for a in authors if a][:30],
        "year": work.get("publication_year"),
        "venue": venue,
        "work_type": work.get("type"),
    }


@router.post("/{source}/{dataset_id}/candidates")
def add_paper(source: str, dataset_id: str, body: AddPaperBody,
              reviewer: Reviewer = Depends(require_reviewer)) -> Dict[str, Any]:
    """Add a paper the search missed, called primary by this reviewer."""
    source = _source(source)
    doi = normalize_doi(body.doi)
    if not doi:
        raise HTTPException(status_code=400, detail="Not a DOI")
    work = fetch_openalex_work(doi)
    note = (body.note or "").strip() or None
    evidence = {FOUND_BY_REVIEWER: {"reviewer": reviewer.login, "openalex_found": bool(work)}}
    with _conn() as conn, conn.cursor(row_factory=dict_row) as cursor:
        _lock_review(cursor, source, dataset_id)
        cursor.execute(
            f"""
            INSERT INTO {CANDIDATES_TABLE}
                (source, dataset_id, doi, title, authors, year, venue, work_type, found_by, evidence,
                 review_call, reviewed_by, reviewed_at, review_note)
            VALUES (%(source)s, %(ds)s, %(doi)s, %(title)s, %(authors)s::jsonb, %(year)s, %(venue)s, %(type)s,
                    ARRAY[%(fb)s]::text[], %(evidence)s::jsonb, 'primary', %(who)s, now(), %(note)s)
            ON CONFLICT (source, dataset_id, lower(doi)) DO UPDATE SET
                found_by = CASE WHEN %(fb)s = ANY({CANDIDATES_TABLE}.found_by) THEN {CANDIDATES_TABLE}.found_by
                                ELSE {CANDIDATES_TABLE}.found_by || ARRAY[%(fb)s]::text[] END,
                evidence = {CANDIDATES_TABLE}.evidence || EXCLUDED.evidence,
                title = COALESCE({CANDIDATES_TABLE}.title, EXCLUDED.title),
                review_call = 'primary', reviewed_by = EXCLUDED.reviewed_by, reviewed_at = now(),
                review_note = EXCLUDED.review_note, updated_at = now()
            """,
            {"source": source, "ds": dataset_id, "doi": doi, "title": work.get("title"),
             "authors": json.dumps(work.get("authors") or []), "year": work.get("year"),
             "venue": work.get("venue"), "type": work.get("work_type"), "fb": FOUND_BY_REVIEWER,
             "evidence": json.dumps(evidence), "who": reviewer.login, "note": note},
        )
        _refresh_status(cursor, source, dataset_id, reviewer)
        conn.commit()
        logger.info("Reviewer %s added %s as primary for %s %s", reviewer.login, doi, source, dataset_id)
        return _detail(cursor, source, dataset_id)


@router.post("/{source}/{dataset_id}/no-primary-paper")
def no_primary_paper(source: str, dataset_id: str, body: NoPaperBody,
                     reviewer: Reviewer = Depends(require_reviewer)) -> Dict[str, Any]:
    """
    None of the papers is the dataset's own: call every uncalled one
    not_primary and close the dataset as rejected.

    Refused (409) while a paper is called primary or unsure. Either call
    means the dataset is not settled: review_status() would make it confirmed
    or unsure, so closing it here would take it out of the queue with an open
    question on it, and the next call would flip it back.
    """
    source = _source(source)
    note = (body.note or "").strip() or None
    with _conn() as conn, conn.cursor(row_factory=dict_row) as cursor:
        _lock_review(cursor, source, dataset_id)
        cursor.execute(
            f"SELECT doi, title, review_call FROM {CANDIDATES_TABLE} WHERE source = %s AND dataset_id = %s "
            "AND review_call IN ('primary', 'unsure') ORDER BY doi", (source, dataset_id))
        open_calls = cursor.fetchall()
        if any(c["review_call"] == CALL_PRIMARY for c in open_calls):
            raise HTTPException(status_code=409, detail="A paper is called primary; clear that call first")
        unsure = [c for c in open_calls if c["review_call"] == CALL_UNSURE]
        if unsure:
            raise HTTPException(status_code=409, detail=unsure_blocks_message(unsure))
        cursor.execute(
            f"""
            UPDATE {CANDIDATES_TABLE}
            SET review_call = 'not_primary', reviewed_by = %s, reviewed_at = now(), updated_at = now()
            WHERE source = %s AND dataset_id = %s AND review_call IS NULL
            """,
            (reviewer.login, source, dataset_id),
        )
        cursor.execute(
            f"""
            UPDATE {REVIEWS_TABLE}
            SET status = %s, reviewed_by = %s, reviewed_at = now(), review_note = %s, updated_at = now()
            WHERE source = %s AND dataset_id = %s
            """,
            (STATUS_REJECTED, reviewer.login, note, source, dataset_id),
        )
        conn.commit()
        logger.info("Reviewer %s: no primary paper for %s %s", reviewer.login, source, dataset_id)
        return _detail(cursor, source, dataset_id)
