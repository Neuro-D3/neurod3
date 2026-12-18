"""
Resolve DANDI dandiset -> paper DOIs/titles.

Adapted from find_reuse src/indirect_pipeline/dandi_primary_papers.py, but scoped for DAG use:
- fetch dandiset version metadata from DANDI API
- extract paper DOIs from relatedResource + description
- resolve titles/IDs via Crossref/OpenAlex
- provide detailed telemetry for throttling/retries/errors
"""

from __future__ import annotations

from dataclasses import dataclass, field
import logging
import re
from typing import Any, Dict, List, Optional, Set

import requests

from utils.confirmed_primary_papers import (
    CONFIRMED_PRIMARY_PAPERS,
    RELATION as CONFIRMED_RELATION,
    SOURCE as CONFIRMED_SOURCE,
)
from utils.tool_papers import mark_tool_papers
from utils.find_reuse_core import (
    Telemetry,
    drop_cut_off_papers,
    extract_dois_from_text,
    http_get_json,
    normalize_doi,
    resolve_crossref_metadata,
    resolve_zenodo_metadata,
    resolve_openalex_work,
)

logger = logging.getLogger(__name__)


DANDI_API_URL = "https://api.dandiarchive.org/api"


# DataCite relation types seen in DANDI metadata. "Describes" points the wrong
# way in DataCite terms, but DANDI submitters use it for their own paper (e.g.
# 000115, 000165); it only counts when the resource is a paper, as in the SPARC
# resolver and find_reuse.
PRIMARY_PAPER_RELATIONS = {
    "dcite:IsDescribedBy",
    "dcite:IsPublishedIn",
    "dcite:IsSupplementTo",
    "dcite:Describes",
}

# doi_source of a paper a reviewer confirmed in the review tab
# (primary_paper_candidates.review_call = 'primary').
REVIEW_TAB_SOURCE = "primary_paper_review"

# Papers a dandiset links that are not its own paper. Every citation of a
# primary paper is read as a candidate reuse of the dataset, so a background
# review linked as a primary paper pulls in hundreds of unrelated papers.
# dandiset -> {doi: reason}.
EXCLUDED_PRIMARY_PAPERS: Dict[str, Dict[str, str]] = {
    "000336": {
        "10.1016/j.tins.2012.11.006": "background review (Larkum 2013), linked as Describes",
        "10.1016/j.neuron.2018.10.003": "background review (Keller & Mrsic-Flogel 2018), linked as Describes",
        "10.1038/s41597-023-02214-y": "data paper of OpenScope Credit Assignment (000037), linked as Describes",
    },
    "000871": {
        "10.1038/s41597-023-02214-y": "data paper of OpenScope Credit Assignment (000037), linked as Describes",
    },
}

SECONDARY_PAPER_RELATIONS = {
    "dcite:IsCitedBy",
    "dcite:IsReferencedBy",
    "dcite:Cites",
    "dcite:IsSourceOf",
    "dcite:IsDerivedFrom",
    "dcite:IsPartOf",
}

# Resource types that represent papers (journal articles or preprints).
PAPER_RESOURCE_TYPES = {
    "dcite:JournalArticle",
    "dcite:Preprint",
    "dcite:DataPaper",
    "dcite:ConferencePaper",
    "dcite:ConferenceProceeding",
}


def _has_doi_identifier(resource: Dict[str, Any]) -> bool:
    identifier = resource.get("identifier", "") or ""
    if identifier:
        if isinstance(identifier, str):
            if identifier.startswith(("doi:", "DOI:", "10.")) or "doi.org/" in identifier:
                return True
    url = resource.get("url", "") or ""
    if isinstance(url, str) and url:
        if "doi.org/" in url:
            return True
        if "biorxiv.org/content/10." in url or "medrxiv.org/content/10." in url:
            return True
    return False


def _is_paper_resource(resource: Dict[str, Any]) -> bool:
    resource_type = resource.get("resourceType")
    if resource_type is not None and resource_type not in PAPER_RESOURCE_TYPES:
        return False
    return _has_doi_identifier(resource)


def _extract_doi_from_resource(resource: Dict[str, Any]) -> Optional[str]:
    identifier = resource.get("identifier", "") or ""
    if isinstance(identifier, str) and identifier:
        if identifier.startswith("doi:"):
            return normalize_doi(identifier[4:])
        if identifier.startswith("DOI:"):
            return normalize_doi(identifier[4:])
        if identifier.startswith("10."):
            return normalize_doi(identifier)
        if "doi.org/" in identifier:
            return normalize_doi(identifier.split("doi.org/")[-1])

    url = resource.get("url", "") or ""
    if isinstance(url, str) and url:
        if "doi.org/" in url:
            return normalize_doi(url.split("doi.org/")[-1])
        if "biorxiv.org/content/" in url or "medrxiv.org/content/" in url:
            # .../content/10.1101/2021.03.09.434621v2(.full)(.pdf): the DOI ends
            # before the version suffix or a .full / .pdf page name.
            m = _PREPRINT_URL_DOI.search(url)
            if m:
                return normalize_doi(m.group(1))
    return None


_PREPRINT_URL_DOI = re.compile(r"(10\.[0-9]{4,}/[0-9][0-9.]*[0-9])")


def _get_dandiset_version_metadata(
    session: requests.Session,
    dandiset_id: str,
    version: str,
    *,
    telemetry: Telemetry,
    min_interval_seconds: float,
    max_retries: int,
    backoff_seconds: float,
) -> Optional[Dict[str, Any]]:
    url = f"{DANDI_API_URL}/dandisets/{dandiset_id}/versions/{version}/"
    data = http_get_json(
        session,
        url,
        timeout=30,
        min_interval_seconds=min_interval_seconds,
        max_retries=max_retries,
        backoff_seconds=backoff_seconds,
        telemetry=telemetry,
    )
    return data


@dataclass
class PaperResolutionResult:
    papers: List[Dict[str, Any]] = field(default_factory=list)
    telemetry: Dict[str, Any] = field(default_factory=dict)
    reason: Optional[str] = None
    error: Optional[str] = None


def resolve_papers_for_dandiset(
    *,
    dandiset_id: str,
    dandiset_title: Optional[str],
    dandiset_description: Optional[str],
    dandiset_version: Optional[str],
    include_secondary_relations: bool = False,
    min_interval_seconds: float = 0.2,
    max_retries: int = 6,
    backoff_seconds: float = 2.0,
    reviewed_calls: Optional[Dict[str, Set[str]]] = None,
) -> PaperResolutionResult:
    """
    Resolve paper DOIs + metadata for a single dandiset.

    Sources:
    - DANDI version metadata `relatedResource`
    - DANDI version metadata `description` (and fallback to DB description passed in)
    - papers a reviewer confirmed for the dandiset: utils/confirmed_primary_papers.py
      and the review tab's calls (`reviewed_calls`, from
      utils.primary_paper_reviews.reviewed_paper_calls: {"primary": {doi},
      "not_primary": {doi}, "unsure": {doi}}). A not_primary or unsure call
      there overrides the file: only a paper called primary is returned.

    EXCLUDED_PRIMARY_PAPERS are left out whatever the source.
    """
    telemetry = Telemetry()
    session = requests.Session()
    session.headers.update(
        {
            "User-Agent": "NeuroD3/DANDIPaperMapping",
            "Accept": "application/json",
        }
    )

    # Choose which relations to include
    target_relations = set(PRIMARY_PAPER_RELATIONS)
    if include_secondary_relations:
        target_relations |= set(SECONDARY_PAPER_RELATIONS)

    # Determine which version to query
    version = dandiset_version or "draft"
    meta = _get_dandiset_version_metadata(
        session,
        dandiset_id,
        version,
        telemetry=telemetry,
        min_interval_seconds=min_interval_seconds,
        max_retries=max_retries,
        backoff_seconds=backoff_seconds,
    )
    if not meta and version != "draft":
        # fallback to draft if published version is missing
        version = "draft"
        meta = _get_dandiset_version_metadata(
            session,
            dandiset_id,
            version,
            telemetry=telemetry,
            min_interval_seconds=min_interval_seconds,
            max_retries=max_retries,
            backoff_seconds=backoff_seconds,
        )

    if not meta:
        return PaperResolutionResult(
            papers=[],
            telemetry=telemetry.to_dict(),
            reason="dandi_metadata_unavailable",
            error=None,
        )

    # Excluded DOIs count as seen, so neither source adds them.
    seen: Set[str] = {d.lower() for d in EXCLUDED_PRIMARY_PAPERS.get(dandiset_id, {})}
    papers: List[Dict[str, Any]] = []

    # 1) relatedResource entries
    resources = meta.get("relatedResource", []) or []
    if isinstance(resources, list):
        for r in resources:
            if not isinstance(r, dict):
                continue
            relation = r.get("relation", "") or ""
            if relation not in target_relations:
                continue
            if not _is_paper_resource(r):
                continue
            doi = _extract_doi_from_resource(r)
            if not doi or doi.lower() in seen:
                continue
            seen.add(doi.lower())
            papers.append(
                {
                    "doi": doi,
                    "relation_type": relation,
                    "source": "relatedResource",
                    "resource_type": r.get("resourceType"),
                    "name": r.get("name"),
                    "url": r.get("url"),
                    "title": None,
                    "openalex_id": None,
                }
            )

    # 2) description DOIs: prefer DANDI metadata description; fallback to DB description
    desc_meta = meta.get("description")
    desc_text = None
    if isinstance(desc_meta, str) and desc_meta.strip():
        desc_text = desc_meta
    elif isinstance(dandiset_description, str) and dandiset_description.strip():
        desc_text = dandiset_description

    for doi in extract_dois_from_text(desc_text):
        if doi.lower() in seen:
            continue
        seen.add(doi.lower())
        papers.append(
            {
                "doi": doi,
                "relation_type": "description",
                "source": "description",
                "resource_type": None,
                "name": None,
                "url": f"https://doi.org/{doi}",
                "title": None,
                "openalex_id": None,
            }
        )

    # 3) papers a reviewer confirmed for this dandiset: the find_reuse review file
    #    (utils/confirmed_primary_papers.py), then the review tab's calls.
    reviewed_calls = reviewed_calls or {}
    rejected = {d.lower() for call in ("not_primary", "unsure") for d in reviewed_calls.get(call, ())}
    confirmed = [(d, CONFIRMED_SOURCE) for d in CONFIRMED_PRIMARY_PAPERS.get(dandiset_id, {})]
    confirmed += [(d, REVIEW_TAB_SOURCE) for d in sorted(reviewed_calls.get("primary", ()))]
    for doi, confirmed_source in confirmed:
        doi = normalize_doi(doi)
        if not doi or doi.lower() in seen or doi.lower() in rejected:
            continue
        seen.add(doi.lower())
        papers.append(
            {
                "doi": doi,
                "relation_type": CONFIRMED_RELATION,
                "source": confirmed_source,
                "resource_type": None,
                "name": None,
                "url": f"https://doi.org/{doi}",
                "title": None,
                "openalex_id": None,
            }
        )

    if not papers:
        return PaperResolutionResult(
            papers=[],
            telemetry=telemetry.to_dict(),
            reason="no_dois_found",
            error=None,
        )

    # 4) Resolve paper titles/ids
    for p in papers:
        doi = p.get("doi")
        if not doi:
            continue

        # Zenodo DOIs are often not well-covered by Crossref/OpenAlex for titles/authors.
        # Resolve via Zenodo API first, then fall back to Crossref/OpenAlex as needed.
        if str(doi).lower().startswith("10.5281/zenodo."):
            z = resolve_zenodo_metadata(
                session,
                doi,
                telemetry=telemetry,
                min_interval_seconds=min_interval_seconds,
                max_retries=max_retries,
                backoff_seconds=backoff_seconds,
            )
            if z.get("title"):
                p["title"] = z.get("title")
                p["paper_metadata_source"] = "zenodo"
            if z.get("authors"):
                p["authors"] = z.get("authors")
                p["paper_metadata_source"] = p.get("paper_metadata_source") or "zenodo"
            if z.get("publication_date"):
                p["publication_date"] = z.get("publication_date")
                p["paper_metadata_source"] = p.get("paper_metadata_source") or "zenodo"
            if z.get("publication_year") is not None:
                p["publication_year"] = z.get("publication_year")
                p["paper_metadata_source"] = p.get("paper_metadata_source") or "zenodo"
            if z.get("url") and (not p.get("url") or "doi.org/" in str(p.get("url"))):
                p["url"] = z.get("url")

        # Try Crossref first (fast, reliable) – fetch once and extract title+authors.
        cr = resolve_crossref_metadata(
            session,
            doi,
            telemetry=telemetry,
            min_interval_seconds=min_interval_seconds,
            max_retries=max_retries,
            backoff_seconds=backoff_seconds,
        )
        if cr.get("title"):
            p["title"] = cr.get("title")
            p["paper_metadata_source"] = "crossref"
        if cr.get("authors"):
            p["authors"] = cr.get("authors")
            p["paper_metadata_source"] = p.get("paper_metadata_source") or "crossref"
        if cr.get("publication_date"):
            p["publication_date"] = cr.get("publication_date")
        if cr.get("publication_year"):
            p["publication_year"] = cr.get("publication_year")

        # If Crossref didn't populate what we need, fall back to OpenAlex (fetch once).
        if not p.get("title") or not p.get("authors") or not p.get("openalex_id"):
            oa = resolve_openalex_work(
                session,
                doi,
                telemetry=telemetry,
                min_interval_seconds=min_interval_seconds,
                max_retries=max_retries,
                backoff_seconds=backoff_seconds,
            )
            if not p.get("title") and oa.get("title"):
                p["title"] = oa.get("title")
            if not p.get("openalex_id") and oa.get("openalex_id"):
                p["openalex_id"] = oa.get("openalex_id")
            if not p.get("authors") and oa.get("authors"):
                p["authors"] = oa.get("authors")
            if not p.get("publication_date") and oa.get("publication_date"):
                p["publication_date"] = oa.get("publication_date")
            if not p.get("publication_year") and oa.get("publication_year"):
                p["publication_year"] = oa.get("publication_year")
            if (oa.get("title") or oa.get("openalex_id") or oa.get("authors")) and not p.get("paper_metadata_source"):
                p["paper_metadata_source"] = "openalex"
            if not p.get("journal") and oa.get("journal"):
                p["journal"] = oa["journal"]
            if not p.get("senior_author_country") and oa.get("senior_author_country"):
                p["senior_author_country"] = oa["senior_author_country"]

        # Keep a normalized DOI for storage safety
        p["doi"] = normalize_doi(doi)

    # Drop any entries that failed DOI normalization, and cut-off DOIs
    papers = mark_tool_papers(drop_cut_off_papers([p for p in papers if p.get("doi")]))

    return PaperResolutionResult(
        papers=papers,
        telemetry=telemetry.to_dict(),
        reason=None,
        error=None,
    )

