"""
Find the primary paper of a dataset whose archive metadata names none, and
turn the result into a review for a person to confirm.

find_reuse (catalystneuro/find_reuse) asks a model to name the paper from
memory; its own review rejected 112 of the model's 159 picks, most of them
made-up DOIs (docs/FIND_REUSE_PRIMARY_PAPERS.md). Here the order is reversed:
real papers are searched for first, and the model only chooses among them.

Candidates come from three places, each recorded as the candidate's linkage
(``found_by``):

``names_dataset_id``
    Europe PMC full-text search for the dataset's ID or URL. A paper whose
    authors deposited the data usually names it, so the primary paper is often
    here, next to papers that reused the data.
``author_title_search``
    OpenAlex search on the dataset's title, filtered to papers by one of its
    authors and published around the time the dataset was created.
``llm_memory``
    find_reuse's question, "which paper is this dataset from?", answered from
    memory. The DOI is looked up and kept only when it resolves to the title
    the model gave; when it resolves to another paper (find_reuse's main
    failure), the model's title is searched instead.

Every candidate is then looked up in OpenAlex (title, authors, year, venue,
abstract), and the model is shown the dataset and the candidates and asked
which, if any, is the primary paper, with a 1-10 confidence and a reason.
Nothing here writes a primary paper: the result is a review that a person
confirms or rejects (see dags/primary_paper_search.py for the tables).
"""

from __future__ import annotations

import json
import logging
import re
import time
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple
from urllib.parse import quote

import requests

from utils.classify_fulltext_reuse import (
    DEFAULT_MODEL as CLASSIFIER_DEFAULT_MODEL,
    FATAL_HTTP_STATUSES,
    OPENROUTER_API_URL,
    _is_empty_completion,
    _session as _llm_session,
    get_api_key_for,
    provider_for,
    uses_openrouter,
)
from utils.find_reuse_core import (
    ApiQuotaExhausted,
    HttpFetchFailed,
    Telemetry,
    http_get_json,
    is_paper,
    normalize_doi,
)
from utils.titles import clean_title

logger = logging.getLogger(__name__)

# Bump when the choice prompt or the candidate searches change in a way that
# should re-ask datasets already proposed.
PROMPT_VERSION = 1
DEFAULT_MODEL = CLASSIFIER_DEFAULT_MODEL
DEFAULT_REASONING_EFFORT = "medium"

FOUND_BY_ID_MENTION = "names_dataset_id"
FOUND_BY_AUTHOR_TITLE = "author_title_search"
FOUND_BY_LLM_MEMORY = "llm_memory"
FOUND_BY_FIND_REUSE_REVIEW = "find_reuse_review"
FOUND_BY_EXCLUSION_LIST = "exclusion_list"
FOUND_BY_REVIEWER = "reviewer_added"
FOUND_BY_LABELS = {
    FOUND_BY_ID_MENTION: "Names the dataset ID in its text (Europe PMC)",
    FOUND_BY_AUTHOR_TITLE: "Author + title search (OpenAlex)",
    FOUND_BY_LLM_MEMORY: "Named by the model from memory, DOI checked",
    FOUND_BY_FIND_REUSE_REVIEW: "find_reuse review",
    FOUND_BY_EXCLUSION_LIST: "D3 exclusion list (known wrong)",
    FOUND_BY_REVIEWER: "Added by a reviewer",
}

EUROPE_PMC_SEARCH = "https://www.ebi.ac.uk/europepmc/webservices/rest/search"
OPENALEX_WORKS = "https://api.openalex.org/works"

# Europe PMC queries that find papers naming a dataset, per archive. The first
# is an exact URL; the second the bare ID next to the archive's name, which is
# how most data-availability sections cite a deposit.
ID_MENTION_QUERIES: Dict[str, Sequence[str]] = {
    "DANDI": ('"dandiarchive.org/dandiset/{id}"', '"{id}" AND (DANDI OR dandiarchive)'),
    "OpenNeuro": ('"openneuro.org/datasets/{id}"', '"{id}" AND OpenNeuro'),
    "SPARC": ('"sparc.science/datasets/{id}"',),
    "CRCNS": ('"{id}" AND CRCNS',),
}

EUROPE_PMC_TIMEOUT = 60
EUROPE_PMC_RETRIES = 3
# The model thinks before it answers and the thinking counts against
# max_tokens; at 2,000 a memory answer was cut off in 2 of 5 trial datasets.
MEMORY_MAX_TOKENS = 6000
CHOICE_MAX_TOKENS = 8000

MAX_ID_MENTION_CANDIDATES = 8
MAX_AUTHOR_TITLE_CANDIDATES = 6
MAX_CANDIDATES = 12
MAX_SEARCH_AUTHORS = 3
# Primary papers come out up to a few years before the deposit (data shared
# after publication) or shortly after it (deposited for review).
YEARS_BEFORE_DATASET = 6
YEARS_AFTER_DATASET = 2
# Share of the model's title words that must appear in the DOI's real title for
# a memory pick to count as that paper.
TITLE_MATCH_THRESHOLD = 0.6
MAX_DESCRIPTION_CHARS = 2000
MAX_ABSTRACT_CHARS = 1200
MAX_CONTRIBUTORS = 15

# Titles of notices about a paper, not of the paper itself. Each alternative is
# a notice's own wording: a real paper can start with "Correction of motion
# artifacts ...", "Decision-making in ...", "Retraction of neurites ..." or
# "Review of ...", so a bare first word is never enough. OpenAlex's type
# (NOT_A_PAPER_TYPES) catches the notices these miss.
_NOT_A_PRIMARY_TITLE = re.compile(
    r"^\s*(?:"
    r"(?:publisher|author)\s+correction\b"          # "Author Correction: <title>"
    r"|correction(?:\s+to)?\s*:"                    # "Correction: <title>", "Correction to: <title>"
    r"|correction\s+to\s+[\"“'‘]"                    # ACS: Correction to “<title>”
    r"|correction\s+for\s+\S+(?:\s+\S+)?\s+et\s+al\b"   # PNAS: "Correction for Smith et al., <title>"
    r"|(?:erratum|corrigendum)\b"                   # "Erratum: <title>", "Corrigendum to <title>"
    r"|retraction\s*:"                               # "Retraction: <title>"
    r"|retraction\s+(?:note|notice)\b"              # "Retraction Note: <title>", "Retraction notice to <title>"
    r"|decision\s+letter\b"                         # eLife's "Decision letter: <title>"
    r"|author\s+response\b"                         # eLife's "Author response: <title>"
    r"|review\s+of\s*:"                             # "Review of: <title>" (a posted peer review)
    r"|reviewer\s*#?\s*\d"                          # "Reviewer #2 (Public Review): ..."
    r"|referee\s+report\b"
    r"|faculty\s+opinions\s+recommendation\b"
    r")",
    re.I,
)

# OpenAlex work types that are a notice or a review of a paper.
NOT_A_PAPER_TYPES = frozenset({"peer-review", "erratum", "retraction"})


def is_notice(title: Optional[str], work_type: Optional[str] = None) -> bool:
    """True for a correction, erratum, retraction notice or peer-review document: never a primary paper."""
    return bool(_NOT_A_PRIMARY_TITLE.match(title or "")) or (work_type or "") in NOT_A_PAPER_TYPES


class LookupFailed(RuntimeError):
    """
    A search or a paper lookup got no answer (timeouts, 429s or 5xx until the
    retries ran out), so what it would have returned is unknown. The dataset
    is saved as ``error`` and searched again on the next run; saving it as "no
    candidates" would write it off on one bad day at Europe PMC or OpenAlex.
    """


# Statuses that are an answer about this one request: the service read it and
# will say the same next week (a query it cannot parse, a DOI it does not
# have, a URL too long). Anything else is no answer.
REFUSED_FOR_GOOD_STATUSES = frozenset({400, 404, 410, 414, 422})


def _get_json(session: requests.Session, url: str, *, telemetry: Telemetry, what: str, **kwargs) -> Optional[Dict[str, Any]]:
    """
    ``http_get_json`` for the searches here. None means the service answered
    and has nothing (a 404), or refused this one request for good
    (``REFUSED_FOR_GOOD_STATUSES``): asking again would not change it, so the
    search goes on without it.

    Everything else raises ``LookupFailed``, whether or not ``http_get_json``
    retried it: timeouts and 429/5xx until the retries ran out, a connection
    dropped in the middle of the body, a 200 that is an HTML error page, a
    401 or 403 (a rejected key would otherwise write off every dataset), an
    unusual 5xx. A spent quota raises ``ApiQuotaExhausted`` from
    ``http_get_json`` itself.
    """
    try:
        return http_get_json(session, url, telemetry=telemetry, raise_on_failure=True, **kwargs)
    except HttpFetchFailed as exc:
        if exc.status in REFUSED_FOR_GOOD_STATUSES:
            logger.warning("%s was refused and is skipped: %s (status=%s)", what, exc.reason, exc.status)
            return None
        raise LookupFailed(f"{what}: {exc.reason} (status={exc.status})") from exc


# --------------------------------------------------------------------------- #
# Dataset context
# --------------------------------------------------------------------------- #

def contributor_names(contributors: Any, limit: int = MAX_CONTRIBUTORS) -> List[str]:
    """Names from an archive contributor list (DANDI dicts or plain strings)."""
    names: List[str] = []
    for c in contributors or []:
        if isinstance(c, str):
            name = c
        elif isinstance(c, dict):
            name = c.get("name") or " ".join(p for p in (c.get("firstName"), c.get("lastName")) if p)
        else:
            continue
        name = (name or "").strip()
        if name and name not in names:
            names.append(name)
        if len(names) >= limit:
            break
    return names


def author_names(contributors: Any) -> List[str]:
    """People listed as authors or contacts, first; everyone else after them."""
    lead, rest = [], []
    for c in contributors or []:
        roles = c.get("roles") if isinstance(c, dict) else None
        names = contributor_names([c])
        if not names:
            continue
        is_lead = isinstance(roles, list) and any(r in ("dcite:Author", "dcite:ContactPerson") for r in roles)
        (lead if is_lead else rest).extend(n for n in names if n not in lead and n not in rest)
    return lead + rest


def surname(name: str) -> Optional[str]:
    """'Siegle, Josh' -> 'Siegle'; 'Josh Siegle' -> 'Siegle'; organisations -> None."""
    name = (name or "").strip()
    if not name:
        return None
    if "," in name:
        last = name.split(",", 1)[0].strip()
    else:
        parts = name.split()
        if len(parts) > 4:  # "International Brain Laboratory and ..." etc.
            return None
        last = parts[-1]
    last = re.sub(r"[^\w\-' ]", "", last).strip()
    if len(last) < 2 or last.lower() in {"laboratory", "lab", "institute", "consortium", "university", "team"}:
        return None
    return last


def search_title(title: Optional[str]) -> str:
    """The part of a dataset title worth searching for: a quoted paper title if present."""
    title = clean_title(title) or ""
    quoted = re.findall(r"[\"“]([^\"”]{20,})[\"”]", title)
    if quoted:
        return max(quoted, key=len)
    # "Dataset for Smith et al. 2021: Title" -> keep what follows the colon
    m = re.match(r"^(?:data(?:set)?|data set)\s+(?:for|from|of)\b[^:]*:\s*(.{20,})$", title, re.I)
    if m:
        return m.group(1)
    return title


def dataset_year(created_at: Any) -> Optional[int]:
    if created_at is None:
        return None
    year = getattr(created_at, "year", None)
    if year:
        return int(year)
    m = re.match(r"(\d{4})", str(created_at))
    return int(m.group(1)) if m else None


# --------------------------------------------------------------------------- #
# Candidate searches
# --------------------------------------------------------------------------- #

def _candidate(doi: str, found_by: str, evidence: Dict[str, Any], **meta) -> Dict[str, Any]:
    return {"doi": doi, "found_by": [found_by], "evidence": {found_by: evidence}, **meta}


def merge_candidates(groups: Iterable[Iterable[Dict[str, Any]]]) -> List[Dict[str, Any]]:
    """Merge candidates by DOI (case-insensitive), keeping every linkage and its evidence."""
    merged: Dict[str, Dict[str, Any]] = {}
    for group in groups:
        for cand in group:
            key = cand["doi"].lower()
            if key not in merged:
                merged[key] = {**cand, "found_by": list(cand["found_by"]), "evidence": dict(cand["evidence"])}
                continue
            have = merged[key]
            for fb in cand["found_by"]:
                if fb not in have["found_by"]:
                    have["found_by"].append(fb)
            have["evidence"].update(cand["evidence"])
            for k, v in cand.items():
                if k not in ("doi", "found_by", "evidence") and have.get(k) in (None, "", []):
                    have[k] = v
    return list(merged.values())


def find_id_mentions(
    session: requests.Session,
    source: str,
    dataset_id: str,
    *,
    telemetry: Telemetry,
    limit: int = MAX_ID_MENTION_CANDIDATES,
) -> List[Dict[str, Any]]:
    """Papers whose full text names the dataset, oldest first (the deposit precedes reuse)."""
    queries = ID_MENTION_QUERIES.get(source) or ()
    found: Dict[str, Dict[str, Any]] = {}
    for template in queries:
        query = template.format(id=dataset_id)
        url = (f"{EUROPE_PMC_SEARCH}?query={quote(query)}&format=json&pageSize={limit}"
               f"&sort={quote('P_PDATE_D asc')}&resultType=lite")
        # Europe PMC answers slowly (15-25 s a search is common) and sometimes
        # drops the connection; a few patient attempts, then LookupFailed.
        data = _get_json(session, url, timeout=EUROPE_PMC_TIMEOUT, max_retries=EUROPE_PMC_RETRIES,
                         telemetry=telemetry, what=f"Europe PMC search for {source} {dataset_id}")
        results = ((data or {}).get("resultList") or {}).get("result") or []
        for r in results:
            doi = normalize_doi(r.get("doi") or "")
            if not doi or not is_paper(doi) or doi.lower() in found:
                continue
            found[doi.lower()] = _candidate(
                doi, FOUND_BY_ID_MENTION,
                {"query": query, "hit_count": (data or {}).get("hitCount")},
                title=r.get("title"), year=_int(r.get("pubYear")),
            )
        if len(found) >= limit:
            break
    return list(found.values())[:limit]


def find_author_title_matches(
    session: requests.Session,
    title: str,
    authors: Sequence[str],
    year: Optional[int],
    *,
    telemetry: Telemetry,
    limit: int = MAX_AUTHOR_TITLE_CANDIDATES,
    per_query: int = 3,
) -> List[Dict[str, Any]]:
    """OpenAlex title search, once per lead author, restricted to that author and the dataset's years."""
    term = search_title(title)
    if not term or len(term) < 8:
        return []
    surnames = [s for s in (surname(a) for a in authors) if s][:MAX_SEARCH_AUTHORS]
    filters_base = []
    if year:
        filters_base.append(f"publication_year:{year - YEARS_BEFORE_DATASET}-{year + YEARS_AFTER_DATASET}")
    found: Dict[str, Dict[str, Any]] = {}
    for last in surnames or [None]:
        filters = list(filters_base)
        if last:
            filters.append(f"raw_author_name.search:{last}")
        url = (f"{OPENALEX_WORKS}?search={quote(term[:200])}&per_page={per_query}"
               f"&select=doi,title,publication_year,type")
        if filters:
            url += "&filter=" + quote(",".join(filters), safe=":,-")
        data = _get_json(session, url, timeout=30, telemetry=telemetry,
                         what=f"OpenAlex author and title search ({last or 'no author'})")
        for r in (data or {}).get("results") or []:
            doi = normalize_doi(r.get("doi") or "")
            if not doi or not is_paper(doi) or doi.lower() in found:
                continue
            if is_notice(r.get("title"), r.get("type")):
                continue
            found[doi.lower()] = _candidate(
                doi, FOUND_BY_AUTHOR_TITLE,
                {"search": term[:200], "author": last, "years": filters_base[0] if filters_base else None},
                title=r.get("title"), year=r.get("publication_year"),
            )
        if len(found) >= limit:
            break
    return list(found.values())[:limit]


# --------------------------------------------------------------------------- #
# OpenAlex metadata
# --------------------------------------------------------------------------- #

def abstract_from_inverted_index(index: Optional[Dict[str, List[int]]]) -> Optional[str]:
    if not isinstance(index, dict) or not index:
        return None
    positions: List[Tuple[int, str]] = []
    for word, where in index.items():
        for i in where or []:
            positions.append((int(i), word))
    return " ".join(w for _, w in sorted(positions)) or None


def fetch_work(session: requests.Session, doi: str, *, telemetry: Telemetry) -> Optional[Dict[str, Any]]:
    """
    Title, authors, year, venue, type and abstract of a DOI from OpenAlex.
    None when OpenAlex does not know the DOI; LookupFailed when it did not answer.
    """
    url = (f"{OPENALEX_WORKS}/doi:{quote(doi, safe='/')}"
           "?select=doi,title,publication_year,type,authorships,primary_location,abstract_inverted_index")
    data = _get_json(session, url, timeout=30, telemetry=telemetry, what=f"OpenAlex lookup of {doi}")
    if not data or not data.get("title"):
        return None
    location = data.get("primary_location") or {}
    venue = ((location.get("source") or {}).get("display_name")) if isinstance(location, dict) else None
    return {
        "title": clean_title(data.get("title")),
        "year": data.get("publication_year"),
        "type": data.get("type"),
        "venue": venue,
        "authors": [((a.get("author") or {}).get("display_name")) for a in (data.get("authorships") or [])
                    if (a.get("author") or {}).get("display_name")],
        "abstract": abstract_from_inverted_index(data.get("abstract_inverted_index")),
    }


def search_work_by_title(session: requests.Session, title: str, *, telemetry: Telemetry) -> Optional[Dict[str, Any]]:
    """Best OpenAlex match for an exact-ish title: (doi, title) when the titles agree."""
    if not title or len(title) < 10:
        return None
    url = f"{OPENALEX_WORKS}?search={quote(title[:200])}&per_page=3&select=doi,title"
    data = _get_json(session, url, timeout=30, telemetry=telemetry, what="OpenAlex title search")
    for r in (data or {}).get("results") or []:
        doi = normalize_doi(r.get("doi") or "")
        if doi and is_paper(doi) and title_overlap(title, r.get("title")) >= TITLE_MATCH_THRESHOLD:
            return {"doi": doi, "title": r.get("title")}
    return None


_WORD = re.compile(r"[a-z0-9]+")
_STOP = frozenset("a an and the of in on for to with by from at as is are into via its their".split())


def _words(text: Optional[str]) -> set:
    return {w for w in _WORD.findall((text or "").lower()) if w not in _STOP and len(w) > 1}


def title_overlap(claimed: Optional[str], actual: Optional[str]) -> float:
    """Share of the claimed title's words that appear in the actual title (0-1)."""
    a, b = _words(claimed), _words(actual)
    if not a or not b:
        return 0.0
    return len(a & b) / len(a)


# --------------------------------------------------------------------------- #
# LLM
# --------------------------------------------------------------------------- #

def call_llm_json(
    prompt: str,
    *,
    model: str = DEFAULT_MODEL,
    api_key: Optional[str] = None,
    reasoning_effort: Optional[str] = DEFAULT_REASONING_EFFORT,
    max_tokens: int = CHOICE_MAX_TOKENS,
    timeout: int = 180,
    max_retries: int = 3,
) -> Dict[str, Any]:
    """
    One JSON-mode chat completion through OpenRouter.

    Returns ``{"data": parsed dict or None, "usage": dict or None, "error": str or None,
    "error_kind": str or None, "fatal": bool}``. ``fatal`` marks errors that the
    next dataset would hit too (spent credit, rejected key).
    """
    key = api_key or get_api_key_for(model)
    if not key:
        return _llm_error("no_api_key", f"No API key for {model}", fatal=True)
    if not uses_openrouter(model):
        return _llm_error("bad_model", f"{model} is not an OpenRouter model slug (vendor/model)", fatal=True)
    payload: Dict[str, Any] = {
        "model": model,
        "messages": [{"role": "user", "content": prompt}],
        "max_tokens": max_tokens,
        "temperature": 0.0,
        "response_format": {"type": "json_object"},
        "usage": {"include": True},
    }
    if reasoning_effort:
        payload["reasoning_effort"] = reasoning_effort
    provider = provider_for(model)
    if provider:
        payload["provider"] = {"order": [provider], "allow_fallbacks": False}
    headers = {"Authorization": f"Bearer {key}", "Content-Type": "application/json",
               "HTTP-Referer": "https://github.com/Neuro-D3/neurod3"}

    raw = None
    last_error = None
    for attempt in range(max_retries):
        try:
            resp = _llm_session().post(OPENROUTER_API_URL, headers=headers, json=payload, timeout=timeout)
        except (requests.Timeout, requests.ConnectionError) as exc:
            last_error = f"{type(exc).__name__}: {exc}"
            time.sleep(2 ** attempt)
            continue
        if resp.status_code == 429 or resp.status_code >= 500:
            last_error = f"HTTP {resp.status_code}"
            time.sleep(2 ** (attempt + 1))
            continue
        if resp.status_code != 200:
            return _llm_error("http_error", f"HTTP {resp.status_code}: {resp.text[:300]}",
                              fatal=resp.status_code in FATAL_HTTP_STATUSES)
        try:
            raw = resp.json()
        except ValueError:
            last_error = "response body is not JSON"
            continue
        if not _is_empty_completion(raw):
            break
        last_error = "empty content despite HTTP 200"
        time.sleep(2 ** attempt)
    if raw is None or _is_empty_completion(raw):
        return _llm_error("no_response", last_error or "no response")
    if raw.get("error"):
        return _llm_error("api_error", str(raw["error"])[:300])
    choices = raw.get("choices") or []
    usage = raw.get("usage")
    if not choices:
        return {**_llm_error("no_choices", "response contained no choices"), "usage": usage}
    if choices[0].get("finish_reason") == "length":
        return {**_llm_error("truncated_response", f"hit the {max_tokens}-token cap"), "usage": usage}
    content = (choices[0].get("message") or {}).get("content") or ""
    data = _parse_json_object(content)
    if data is None:
        return {**_llm_error("parse_error", f"not a JSON object: {content[:200]!r}"), "usage": usage}
    return {"data": data, "usage": usage, "error": None, "error_kind": None, "fatal": False}


def _llm_error(kind: str, message: str, fatal: bool = False) -> Dict[str, Any]:
    return {"data": None, "usage": None, "error": message, "error_kind": kind, "fatal": fatal}


def _parse_json_object(content: str) -> Optional[Dict[str, Any]]:
    text = (content or "").strip()
    if text.startswith("```"):
        text = re.sub(r"^```(?:json)?\s*|\s*```$", "", text)
    try:
        data = json.loads(text)
    except json.JSONDecodeError:
        m = re.search(r"\{.*\}", text, re.S)
        if not m:
            return None
        try:
            data = json.loads(m.group(0))
        except json.JSONDecodeError:
            return None
    return data if isinstance(data, dict) else None


def usage_cost(usage: Optional[Dict[str, Any]]) -> float:
    try:
        return float((usage or {}).get("cost") or 0.0)
    except (TypeError, ValueError):
        return 0.0


def _dataset_block(ctx: Dict[str, Any]) -> str:
    authors = "; ".join(ctx.get("contributors") or []) or "Not listed"
    description = (ctx.get("description") or "").strip()[:MAX_DESCRIPTION_CHARS] or "(none)"
    return (f"Archive: {ctx['source']}\n"
            f"Dataset ID: {ctx['dataset_id']}\n"
            f"Name: {ctx.get('title') or '(none)'}\n"
            f"Created: {ctx.get('created') or 'unknown'}\n"
            f"Contributors: {authors}\n"
            f"Description: {description}")


def build_memory_prompt(ctx: Dict[str, Any]) -> str:
    """find_reuse's find_missing_papers prompt (commit 049ed38), for any archive."""
    return f"""You are identifying the primary scientific publication associated with a neuroscience dataset.

{_dataset_block(ctx)}

Based on the dataset name, description, and contributor list, identify the most likely primary publication (journal article or preprint) that describes or is associated with this dataset.

Look for:
1. Paper titles or author names referenced in the dataset name/description
2. Well-known datasets you recognize from the contributor names and description
3. DOIs or paper references embedded in the text

Respond with a JSON object:
{{"found": true/false, "doi": "10.xxxx/..." or null, "title": "paper title" or null, "authors": "First Author et al." or null, "journal": "journal name" or null, "year": YYYY or null, "confidence": 1-10, "reasoning": "brief explanation"}}

If this appears to be a test dataset, workshop exercise, or has no identifiable associated paper, set found=false.
Only set found=true if you can identify a specific paper with reasonable confidence (>=6).
If you know the DOI, always include it. If you only know the title/authors, include those."""


def build_choice_prompt(ctx: Dict[str, Any], candidates: Sequence[Dict[str, Any]]) -> str:
    lines = []
    for i, c in enumerate(candidates, 1):
        how = "; ".join(FOUND_BY_LABELS.get(f, f) for f in c["found_by"])
        abstract = (c.get("abstract") or "").strip()[:MAX_ABSTRACT_CHARS] or "(no abstract)"
        authors = ", ".join((c.get("authors") or [])[:12]) or "unknown"
        lines.append(
            f"[{i}] DOI: {c['doi']}\n"
            f"    Title: {c.get('title') or 'unknown'}\n"
            f"    Authors: {authors}\n"
            f"    Year: {c.get('year') or 'unknown'}   Venue: {c.get('venue') or 'unknown'}   Type: {c.get('type') or 'unknown'}\n"
            f"    How it was found: {how}\n"
            f"    Abstract: {abstract}"
        )
    papers = "\n\n".join(lines)
    return f"""A neuroscience dataset was deposited in a public archive without naming the paper it belongs to. Decide which of the candidate papers below, if any, is its PRIMARY paper: the paper that reports the experiments that produced this data, written by (some of) the people who collected it. A paper that only reuses, reanalyses or cites the data, a review, a methods or software paper, or a paper on related but different data from the same lab is NOT the primary paper.

DATASET
{_dataset_block(ctx)}

CANDIDATE PAPERS
{papers}

Judge each candidate, then choose. Several candidates can be primary (for example a preprint and its published version, or two papers that both report this data); "choice" is the best one. Choose 0 when none is the primary paper; do not guess. Confidence is how sure you are of the choice (or that there is none): 9-10 the paper clearly reports this exact data (same authors, subject, methods, timing); 6-8 probably; 1-5 weak.

Respond with only a JSON object:
{{"candidates": [{{"n": 1, "verdict": "primary" | "related" | "unrelated", "note": "one sentence"}}, ...],
  "choice": <candidate number, or 0>,
  "confidence": <1-10>,
  "reasoning": "two or three sentences on why the choice is (or no candidate is) the primary paper"}}"""


def parse_choice(data: Optional[Dict[str, Any]], n_candidates: int) -> Dict[str, Any]:
    """Validate the model's choice; anything malformed becomes 'no choice' with a warning."""
    out: Dict[str, Any] = {"choice": 0, "confidence": None, "reasoning": None, "verdicts": {}, "warnings": []}
    if not isinstance(data, dict):
        out["warnings"].append("no JSON object")
        return out
    try:
        choice = int(data.get("choice") or 0)
    except (TypeError, ValueError):
        choice = 0
        out["warnings"].append(f"choice {data.get('choice')!r} is not a number")
    if not 0 <= choice <= n_candidates:
        out["warnings"].append(f"choice {choice} is out of range")
        choice = 0
    out["choice"] = choice
    try:
        conf = int(data.get("confidence"))
        out["confidence"] = min(10, max(1, conf))
    except (TypeError, ValueError):
        out["warnings"].append(f"confidence {data.get('confidence')!r} is not a number")
    reasoning = data.get("reasoning")
    out["reasoning"] = str(reasoning).strip()[:2000] if reasoning else None
    for item in data.get("candidates") or []:
        if not isinstance(item, dict):
            continue
        try:
            n = int(item.get("n"))
        except (TypeError, ValueError):
            continue
        verdict = str(item.get("verdict") or "").strip().lower()
        if 1 <= n <= n_candidates and verdict in ("primary", "related", "unrelated"):
            out["verdicts"][n] = {"verdict": verdict, "note": str(item.get("note") or "").strip()[:500] or None}
    return out


# --------------------------------------------------------------------------- #
# One dataset, end to end
# --------------------------------------------------------------------------- #

def llm_memory_candidate(
    session: requests.Session,
    ctx: Dict[str, Any],
    *,
    telemetry: Telemetry,
    model: str,
    reasoning_effort: Optional[str],
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """
    Ask for the paper from memory and keep it only when it checks out.

    Returns (candidates, record). ``record`` keeps what the model said and what
    the check found, for the review and the run summary. When OpenAlex did not
    answer the check, the outcome is ``lookup_failed`` with the reason in
    ``lookup_error``: the pick is dropped, and the answer and its usage stay in
    the record so the run's cost still counts the call. When the model call
    itself failed the outcome is ``error``. Neither means "the model knows no
    paper"; ``propose_for_dataset`` turns both into an ``error`` result.
    """
    result = call_llm_json(build_memory_prompt(ctx), model=model, reasoning_effort=reasoning_effort,
                           max_tokens=MEMORY_MAX_TOKENS)
    record: Dict[str, Any] = {"usage": result["usage"], "error": result["error"],
                              "error_kind": result["error_kind"], "fatal": result["fatal"]}
    data = result["data"] or {}
    record["answer"] = {k: data.get(k) for k in ("found", "doi", "title", "authors", "journal", "year",
                                                 "confidence", "reasoning")} if data else None
    if result["error"] or not data.get("found"):
        record["outcome"] = "error" if result["error"] else "not_found"
        return [], record
    claimed_title = (data.get("title") or "").strip()
    doi = normalize_doi(str(data.get("doi") or ""))
    evidence = {"claimed_doi": data.get("doi"), "claimed_title": claimed_title or None,
                "model_confidence": data.get("confidence")}
    try:
        if doi:
            work = fetch_work(session, doi, telemetry=telemetry)
            if work and (not claimed_title or title_overlap(claimed_title, work["title"]) >= TITLE_MATCH_THRESHOLD):
                record["outcome"] = "doi_checked"
                return [_candidate(doi, FOUND_BY_LLM_MEMORY, {**evidence, "check": "doi resolves to the title given"},
                                   **work)], record
            evidence["doi_resolves_to"] = work["title"] if work else None
        hit = search_work_by_title(session, claimed_title, telemetry=telemetry) if claimed_title else None
    except (LookupFailed, ApiQuotaExhausted) as exc:
        record["outcome"] = "lookup_failed"
        record["lookup_error"] = str(exc)
        record["lookup_fatal"] = isinstance(exc, ApiQuotaExhausted)
        return [], record
    if hit:
        record["outcome"] = "title_recovered"
        return [_candidate(hit["doi"], FOUND_BY_LLM_MEMORY,
                           {**evidence, "check": "the model's DOI did not match its title; found the title instead"},
                           title=hit["title"])], record
    record["outcome"] = "unverified"
    return [], record


def search_candidates(session: requests.Session, ctx: Dict[str, Any], *, telemetry: Telemetry) -> List[List[Dict[str, Any]]]:
    """
    The two searches that do not involve the model: papers naming the dataset
    ID, and the author + title search. One list of candidates per search.
    Raises LookupFailed / ApiQuotaExhausted when a search got no answer.
    """
    return [
        find_id_mentions(session, ctx["source"], ctx["dataset_id"], telemetry=telemetry),
        find_author_title_matches(session, ctx.get("title") or "", ctx.get("authors") or [], ctx.get("created"),
                                  telemetry=telemetry),
    ]


def _lookup_work(session: requests.Session, doi: str, *, telemetry: Telemetry,
                 cache: Optional[Dict[str, Optional[Dict[str, Any]]]]) -> Optional[Dict[str, Any]]:
    """fetch_work, answered from ``cache`` when the DOI was already looked up. A failed lookup is not cached."""
    if cache is None:
        return fetch_work(session, doi, telemetry=telemetry)
    key = doi.lower()
    if key not in cache:
        cache[key] = fetch_work(session, doi, telemetry=telemetry)
    return cache[key]


def propose_for_dataset(
    session: requests.Session,
    ctx: Dict[str, Any],
    *,
    telemetry: Telemetry,
    model: str = DEFAULT_MODEL,
    reasoning_effort: Optional[str] = DEFAULT_REASONING_EFFORT,
    exclude_dois: Iterable[str] = (),
    use_memory: bool = True,
    search_groups: Optional[Sequence[Sequence[Dict[str, Any]]]] = None,
    work_cache: Optional[Dict[str, Optional[Dict[str, Any]]]] = None,
) -> Dict[str, Any]:
    """
    Search, look up, and choose. No database access.

    ``ctx``: source, dataset_id, title, description, contributors (names),
    authors (lead names first), created (year). ``exclude_dois``: papers a
    reviewer already rejected for this dataset; they are never proposed again.

    ``search_groups`` and ``work_cache`` are for a caller that asks several
    models about the same dataset (evals/primary_paper): the result of
    ``search_candidates`` fetched once, and a dict that remembers each
    candidate's OpenAlex record, so every model chooses among the same papers.
    Neither is changed by the search results; the weekly search passes neither.

    Returns {status, candidates, choice_doi, confidence, reasoning, cost_usd,
    usage, memory, warnings, error, error_kind, fatal}. status is
    ``proposed`` (the model chose a paper), ``none_chosen`` (candidates, none
    primary), ``no_candidates`` or ``error``.

    ``no_candidates`` means every search answered and found nothing. A search
    or lookup that got no answer makes the result ``error`` (error_kind
    ``lookup_failed``, or ``quota_exhausted``, which is fatal: the next
    dataset would hit it too), and so does a from-memory question the model
    did not answer. The dataset is then searched again on the next run instead
    of being written off, and the choice is not asked for: a pick from an
    incomplete list of candidates could miss the real paper. A dataset whose
    search fails every week stays ``error`` ("Search failed" in the review
    tab, with the reason); nothing gives up on it.
    """
    excluded = {d.lower() for d in exclude_dois}
    memory: Dict[str, Any] = {}
    try:
        groups = ([list(g) for g in search_groups] if search_groups is not None
                  else search_candidates(session, ctx, telemetry=telemetry))
        if use_memory:
            mem_cands, memory = llm_memory_candidate(session, ctx, telemetry=telemetry, model=model,
                                                     reasoning_effort=reasoning_effort)
            if memory.get("fatal"):
                return _result("error", [], memory=memory, error=memory.get("error"),
                               error_kind=memory.get("error_kind"), fatal=True)
            if memory.get("outcome") == "lookup_failed":
                return _lookup_error(memory.get("lookup_error"), memory, fatal=bool(memory.get("lookup_fatal")))
            if memory.get("outcome") == "error":
                # The model did not answer (a timeout, a cut-off or unreadable
                # reply): one of the three searches is missing.
                return _result("error", [], memory=memory, cost_usd=usage_cost(memory.get("usage")),
                               error=f"The from-memory question failed: {memory.get('error')}",
                               error_kind=memory.get("error_kind") or "memory_failed")
            groups.append(mem_cands)
        candidates = [c for c in merge_candidates(groups) if c["doi"].lower() not in excluded]

        # Look every candidate up; drop DOIs OpenAlex does not know and notices.
        enriched = []
        for cand in candidates[:MAX_CANDIDATES]:
            work = _lookup_work(session, cand["doi"], telemetry=telemetry, cache=work_cache)
            if not work:
                continue
            if is_notice(work.get("title"), work.get("type")):
                continue
            enriched.append({**cand, **{k: v for k, v in work.items() if v not in (None, "", [])}})
    except (LookupFailed, ApiQuotaExhausted) as exc:
        return _lookup_error(str(exc), memory, fatal=isinstance(exc, ApiQuotaExhausted))
    memory_cost = usage_cost(memory.get("usage"))
    if not enriched:
        return _result("no_candidates", [], memory=memory, cost_usd=memory_cost)

    prompt = build_choice_prompt(ctx, enriched)
    result = call_llm_json(prompt, model=model, reasoning_effort=reasoning_effort)
    cost = memory_cost + usage_cost(result["usage"])
    if result["error"]:
        return _result("error", enriched, memory=memory, cost_usd=cost, usage=result["usage"],
                       error=result["error"], error_kind=result["error_kind"], fatal=result["fatal"])
    parsed = parse_choice(result["data"], len(enriched))
    for i, cand in enumerate(enriched, 1):
        verdict = parsed["verdicts"].get(i) or {}
        cand["llm_verdict"] = verdict.get("verdict")
        cand["llm_note"] = verdict.get("note")
        cand["is_llm_choice"] = i == parsed["choice"]
    choice_doi = enriched[parsed["choice"] - 1]["doi"] if parsed["choice"] else None
    return _result("proposed" if choice_doi else "none_chosen", enriched, choice_doi=choice_doi,
                   confidence=parsed["confidence"], reasoning=parsed["reasoning"], memory=memory,
                   cost_usd=cost, usage=result["usage"], warnings=parsed["warnings"])


def _lookup_error(message: Optional[str], memory: Dict[str, Any], *, fatal: bool) -> Dict[str, Any]:
    """The result for a dataset whose search could not be finished; the memory question's cost is kept."""
    return _result("error", [], memory=memory, cost_usd=usage_cost(memory.get("usage")),
                   error=message or "a lookup failed",
                   error_kind="quota_exhausted" if fatal else "lookup_failed", fatal=fatal)


def _result(status: str, candidates: List[Dict[str, Any]], **extra) -> Dict[str, Any]:
    out = {"status": status, "candidates": candidates, "choice_doi": None, "confidence": None,
           "reasoning": None, "cost_usd": 0.0, "usage": None, "memory": {}, "warnings": [],
           "error": None, "error_kind": None, "fatal": False}
    out.update(extra)
    return out


def _int(value: Any) -> Optional[int]:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None
