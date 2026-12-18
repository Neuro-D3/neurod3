"""
Bring the stored DANDI primary papers in line with utils/paper_resolution.py.

Two things the resolver now does differently from when rows were stored:

- EXCLUDED_PRIMARY_PAPERS: papers a dandiset links that are not its own (a
  background review, another dataset's paper). The resolver no longer returns
  them; rows stored before that are removed here: the mapping, its citation
  links and their classifications, for exactly those (dandiset, DOI) pairs.
  These are deleted, not moved: they describe citations of an unrelated paper.
  A dandiset left with no primary paper gets `papers` reset to NULL so the
  next mapping run resolves it again.
- Papers the resolver now finds that are not stored yet: bioRxiv links,
  dcite:Describes links (RESOLVER_FIX_PAPERS, from a scan of all dandisets on
  2026-12-04) and reviewer-confirmed papers (utils/confirmed_primary_papers.py).
  --remap-json lists the dandisets missing one of them, for a targeted
  mapping run (`dataset_ids`); nothing here writes them.

    cd /opt/airflow/dags && python -m utils.dandi_primary_fix               # list only
    cd /opt/airflow/dags && python -m utils.dandi_primary_fix --apply       # delete excluded rows
    cd /opt/airflow/dags && python -m utils.dandi_primary_fix --remap-json  # dandisets to re-map

Re-running after --apply finds nothing to delete. A dandiset drops off the
re-map list once a mapping run has stored its papers and fetched their citing
papers (a failed or unattempted fetch keeps it on the list). On staging,
deploy/gcp/staging/dandi-primary-fix.sh runs all of it.
"""

import argparse
import json
from typing import Dict, Iterable, List, Optional, Tuple

from utils.confirmed_primary_papers import CONFIRMED_PRIMARY_PAPERS
from utils.paper_resolution import EXCLUDED_PRIMARY_PAPERS

# dandiset -> papers the fixed resolver finds in DANDI's relatedResource links
# (bioRxiv / medRxiv page links, dcite:Describes). Scan of all 973 dandisets,
# 2026-12-04; 000336 and 000871 are left out (EXCLUDED_PRIMARY_PAPERS).
RESOLVER_FIX_PAPERS: Dict[str, List[str]] = {
    "000023": ["10.1101/2020.03.31.018820"],
    "000026": ["10.1101/2020.07.28.225011", "10.1101/2020.10.27.357186", "10.1101/2020.10.07.329227",
               "10.1101/2020.08.06.219444"],
    "000115": ["10.1101/2021.03.09.434621"],
    "000165": ["10.1101/2021.01.04.425303"],
    "000212": ["10.1101/2021.09.23.461548", "10.1101/2021.09.30.462671", "10.1126/sciadv.abn3852"],
    "000231": ["10.1101/2022.05.10.491259"],
    "000247": ["10.1101/2021.09.23.461548"],
    "000248": ["10.1101/2023.06.05.543698"],
    "000250": ["10.1101/2021.09.23.461548"],
    "000289": ["10.1101/2021.12.17.473253"],
    "000458": ["10.1101/2022.07.22.501195"],
    "000678": ["10.1101/2023.03.02.530651"],
    "000785": ["10.64898/2025.12.12.694045"],
    "001132": ["10.1101/2024.11.14.623530", "10.1101/2024.11.13.623525"],
    "001174": ["10.1101/2024.06.20.599918"],
    "001195": ["10.7554/elife.105955.1", "10.21203/rs.3.rs-1025403/v1"],
    "001262": ["10.1038/s41597-024-03259-3"],
    "001266": ["10.1101/2023.06.02.543490"],
    "001341": ["10.1101/2025.03.29.646003"],
    "001454": ["10.1101/2023.11.09.566421"],
    "001676": ["10.1101/2024.06.13.598909"],
    "001950": ["10.64898/2026.04.10.717727"],
}

# (kind, table, DOI column), in delete order: labels, citation links, mapping.
_TABLES: List[Tuple[str, str, str]] = [
    ("classifications", "dandi_paper_citation_classifications", "primary_paper_doi"),
    ("citations", "dandi_paper_citations", "primary_paper_doi"),
    ("mappings", "dandi_paper_map", "paper_doi"),
]


def _existing(cursor, table: str) -> bool:
    cursor.execute("SELECT to_regclass(%s) IS NOT NULL;", (f"public.{table}",))
    row = cursor.fetchone()
    return bool(row and row[0])


def _excluded_pairs() -> List[Tuple[str, str]]:
    return [(ds, doi.lower()) for ds, dois in sorted(EXCLUDED_PRIMARY_PAPERS.items()) for doi in sorted(dois)]


def find_excluded_rows(cursor) -> List[Tuple[str, str, Dict[str, int]]]:
    """(dandiset, DOI, {kind: rows}) for every excluded pair that still has rows."""
    found = []
    for ds, doi in _excluded_pairs():
        counts = {}
        for kind, table, doi_col in _TABLES:
            if _existing(cursor, table):
                cursor.execute(f"SELECT count(*) FROM {table} WHERE dandi_id = %s AND lower({doi_col}) = %s;", (ds, doi))
                counts[kind] = cursor.fetchone()[0]
        if any(counts.values()):
            found.append((ds, doi, counts))
    return found


def delete_pairs(cursor, pairs: Iterable[Tuple[str, str]]) -> Dict[Tuple[str, str], Dict[str, int]]:
    """
    Delete the mapping of each (dandiset, DOI) pair with its citation links
    and their classifications. Returns the rows deleted per pair, by kind.
    Leaves `papers` and dataset_status to reset_paper_counts.
    """
    out: Dict[Tuple[str, str], Dict[str, int]] = {}
    for ds, doi in pairs:
        counts = {kind: 0 for kind, _table, _col in _TABLES}
        for kind, table, doi_col in _TABLES:
            if _existing(cursor, table):
                cursor.execute(f"DELETE FROM {table} WHERE dandi_id = %s AND lower({doi_col}) = %s;", (ds, doi.lower()))
                counts[kind] = cursor.rowcount
        out[(ds, doi)] = counts
    return out


def reset_paper_counts(cursor, dataset_ids: Iterable[str]) -> int:
    """
    Recount `papers` for these dandisets after their mappings changed and
    refresh dataset_status. A dandiset left with no primary paper gets NULL,
    so the next mapping run resolves it again. Returns how many were left
    with none.
    """
    from utils.dataset_status import refresh_dataset_status

    ids = sorted(set(dataset_ids))
    if not ids or not _existing(cursor, "dandi_dataset"):
        return 0
    # NULL (not 0) for a dandiset left with none: 0 means "tried, no paper".
    cursor.execute(
        """
        UPDATE dandi_dataset d
        SET papers = NULLIF((SELECT count(*) FROM dandi_paper_map m WHERE m.dandi_id = d.dataset_id), 0)
        WHERE d.dataset_id = ANY(%s);
        """,
        (ids,),
    )
    cursor.execute("SELECT count(*) FROM dandi_dataset WHERE dataset_id = ANY(%s) AND papers IS NULL;", (ids,))
    left_with_none = cursor.fetchone()[0]
    refresh_dataset_status(cursor, "DANDI")
    return left_with_none


def delete_excluded_rows(cursor) -> Dict[str, int]:
    """
    Delete the rows of every excluded (dandiset, DOI) pair, reset `papers` for
    dandisets left with no primary paper, and refresh dataset_status. Leaves
    the transaction to the caller.
    """
    deleted = {"mappings": 0, "citations": 0, "classifications": 0, "datasets_reset": 0}
    touched = set()
    for (ds, _doi), counts in delete_pairs(cursor, _excluded_pairs()).items():
        for kind, n in counts.items():
            deleted[kind] += n
        if any(counts.values()):
            touched.add(ds)
    deleted["datasets_reset"] = reset_paper_counts(cursor, touched)
    return deleted


def expected_papers() -> Dict[str, List[str]]:
    """dandiset -> lowercased DOIs the resolver should now give it (fix + confirmed)."""
    out: Dict[str, List[str]] = {}
    for source in (RESOLVER_FIX_PAPERS, CONFIRMED_PRIMARY_PAPERS):
        for ds, dois in source.items():
            excluded = {d.lower() for d in EXCLUDED_PRIMARY_PAPERS.get(ds, {})}
            for doi in dois:
                if doi.lower() not in excluded and doi.lower() not in out.setdefault(ds, []):
                    out[ds].append(doi.lower())
    return {ds: dois for ds, dois in out.items() if dois}


def datasets_to_remap(cursor) -> List[str]:
    """
    Dandisets we hold with an expected paper that is not stored (in the
    primary map or, for a tool paper, the tool map), or is stored but its
    citing papers were not fetched: the fetch failed or never ran. Plus the
    dandisets the cleanup reset.
    """
    if not (_existing(cursor, "dandi_dataset") and _existing(cursor, "dandi_paper_map")):
        return []
    cursor.execute("SELECT dataset_id FROM dandi_dataset;")
    held = {str(r[0]) for r in cursor.fetchall()}
    # (dandiset, doi) -> are its citing papers settled? Tool papers count as
    # settled: their citation links are kept apart and not needed here.
    stored: Dict[Tuple[str, str], bool] = {}
    if _existing(cursor, "dandi_tool_paper_map"):
        cursor.execute("SELECT dandi_id, lower(paper_doi) FROM dandi_tool_paper_map;")
        stored.update({(str(ds), doi): True for ds, doi in cursor.fetchall()})
    cursor.execute("SELECT 1 FROM information_schema.columns WHERE table_schema = 'public' "
                   "AND table_name = 'dandi_paper_map' AND column_name = 'citations_checked_at';")
    if cursor.fetchone():
        # Settled: fetched (complete, or truncated at the cap), or no status
        # but either checked (nothing to ask OpenAlex about) or with citation
        # links stored (rows from before the status columns). Unsettled: the
        # fetch failed, or was never attempted.
        links = ("EXISTS (SELECT 1 FROM dandi_paper_citations c WHERE c.dandi_id = m.dandi_id "
                 "AND c.primary_paper_doi = m.paper_doi)" if _existing(cursor, "dandi_paper_citations") else "FALSE")
        cursor.execute(
            f"SELECT m.dandi_id, lower(m.paper_doi), "
            f"coalesce(m.citations_status IN ('complete', 'truncated'), m.citations_checked_at IS NOT NULL OR {links}) "
            f"FROM dandi_paper_map m;")
    else:
        cursor.execute("SELECT dandi_id, lower(paper_doi), TRUE FROM dandi_paper_map;")
    stored.update({(str(ds), doi): bool(settled) for ds, doi, settled in cursor.fetchall()})
    missing = {ds for ds, dois in expected_papers().items()
               if ds in held and any(not stored.get((ds, doi), False) for doi in dois)}
    # Dandisets the cleanup left without a paper (papers reset to NULL): a
    # mapping run settles them as mapped or no_paper.
    cursor.execute("SELECT dataset_id FROM dandi_dataset WHERE dataset_id = ANY(%s) AND papers IS NULL;",
                   (sorted(EXCLUDED_PRIMARY_PAPERS),))
    return sorted(missing | {str(r[0]) for r in cursor.fetchall()})


def main(argv: Optional[List[str]] = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--apply", action="store_true", help="delete the excluded rows (default: list only)")
    parser.add_argument("--remap-json", action="store_true",
                        help="print only the dandisets waiting for a re-map, as a JSON list")
    args = parser.parse_args(argv)

    from utils.database import get_db_connection

    with get_db_connection() as conn:
        cursor = conn.cursor()
        if args.remap_json:
            print(json.dumps(datasets_to_remap(cursor)))
            return
        found = find_excluded_rows(cursor)
        for ds, doi, counts in found:
            print(f"{ds}  {doi:<32} {counts}  ({EXCLUDED_PRIMARY_PAPERS[ds].get(doi, '')})")
        print(f"dandisets waiting for a re-map: {len(datasets_to_remap(cursor))}")
        if not found:
            print("nothing to delete")
            return
        if not args.apply:
            print("list only; run with --apply to delete")
            return
        result = delete_excluded_rows(cursor)
        conn.commit()
        print("deleted:", result)


if __name__ == "__main__":
    main()
