"""
Tool and specification papers: kept apart from a dataset's primary papers.

A dataset's README often cites the software that converted it (MNE-BIDS,
BrkRaw) or the format it follows (EEG-BIDS, MEG-BIDS). Those DOIs used to be
stored as primary papers, so every paper that cites MNE-BIDS became a
candidate reuse of each of its 66 OpenNeuro datasets (about 16k citation links
locally).

A DOI on TOOL_PAPERS is never a primary paper. Paper mapping stores it in
`{prefix}_tool_paper_map` instead of `{prefix}_paper_map`; citation links and
classifications that already exist for it live in `{prefix}_tool_paper_citations`
and `{prefix}_tool_paper_citation_classifications`, which have the same columns
as the primary tables. Nothing reads the tool tables for a dataset's reuse or
mention counts. The classification DAG reads them only with
include_tool_papers=True.

The list is exact DOIs, not a cap on how many datasets one paper may be
primary for: real primary papers are shared too (the HBN papers by 11
OpenNeuro datasets, SPARC vagus nerve papers by 7).
"""

from __future__ import annotations

from typing import Any, Dict, Iterable, List, Optional, Tuple

# DOI (lower case) -> (label, kind). kind is "specification" or "software".
TOOL_PAPERS: Dict[str, Tuple[str, str]] = {
    # Data format specifications
    "10.1038/sdata.2016.44": ("BIDS", "specification"),
    "10.1038/s41597-019-0104-8": ("EEG-BIDS", "specification"),
    "10.1038/sdata.2018.110": ("MEG-BIDS", "specification"),
    "10.1038/s41597-019-0105-7": ("iEEG-BIDS", "specification"),
    "10.1038/s41597-022-01164-1": ("PET-BIDS", "specification"),
    "10.31219/osf.io/7nmcp": ("NIRS-BIDS", "specification"),
    "10.7554/elife.78362": ("Neurodata Without Borders", "specification"),
    # Software
    "10.21105/joss.01896": ("MNE-BIDS", "software"),
    "10.3389/fnins.2013.00267": ("MNE-Python", "software"),
    "10.1016/j.neuroimage.2013.10.027": ("MNE", "software"),
    "10.1038/s41592-018-0235-4": ("fMRIPrep", "software"),
    "10.7554/elife.61834": ("SpikeInterface", "software"),
    "10.1016/j.neuroimage.2013.04.127": ("HCP minimal preprocessing pipelines", "software"),
    "10.5281/zenodo.3818615": ("BrkRaw", "software"),
    "10.5281/zenodo.6803744": ("BrkRaw", "software"),
    "10.5281/zenodo.3524401": ("pydeface", "software"),
    "10.5281/zenodo.2587210": ("abcd-hcp-pipeline", "software"),
    "10.5281/zenodo.7768340": ("PETPrep (modified)", "software"),
}

# (table prefix, dataset id column) per archive.
ARCHIVES: List[Tuple[str, str]] = [
    ("dandi", "dandi_id"),
    ("openneuro", "openneuro_id"),
    ("crcns", "crcns_id"),
    ("sparc", "sparc_id"),
]


def tool_paper_label(doi: Optional[str]) -> Optional[str]:
    """The tool's label when `doi` is a tool or specification paper, else None."""
    if not isinstance(doi, str) or not doi.strip():
        return None
    entry = TOOL_PAPERS.get(doi.strip().lower())
    return entry[0] if entry else None


def is_tool_paper(doi: Optional[str]) -> bool:
    return tool_paper_label(doi) is not None


def tool_paper_dois() -> List[str]:
    return sorted(TOOL_PAPERS)


def split_tool_dois(dois: Iterable[str]) -> Tuple[List[str], List[str]]:
    """(primary candidates, tool papers), each in the input order."""
    primary: List[str] = []
    tools: List[str] = []
    for doi in dois:
        (tools if is_tool_paper(doi) else primary).append(doi)
    return primary, tools


def mark_tool_papers(papers: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Set `tool_paper` (the label) on each resolved paper whose DOI is on the list."""
    for paper in papers:
        label = tool_paper_label(paper.get("doi"))
        if label:
            paper["tool_paper"] = label
    return papers


def tool_tables(prefix: str) -> Tuple[str, str, str]:
    """(tool map, tool citations, tool classifications) table names."""
    return (
        f"{prefix}_tool_paper_map",
        f"{prefix}_tool_paper_citations",
        f"{prefix}_tool_paper_citation_classifications",
    )


def tool_map_upsert_sql(prefix: str, id_col: str) -> str:
    """Upsert one (dataset, tool paper) row: (dataset id, DOI, label, doi_source, relation_type, run_id)."""
    table = tool_tables(prefix)[0]
    return f"""
    INSERT INTO {table} ({id_col}, paper_doi, tool_label, doi_source, relation_type, resolved_at, run_id)
    VALUES (%s, %s, %s, %s, %s, NOW(), %s)
    ON CONFLICT ({id_col}, paper_doi) DO UPDATE SET
        tool_label = EXCLUDED.tool_label,
        doi_source = COALESCE(EXCLUDED.doi_source, {table}.doi_source),
        relation_type = COALESCE(EXCLUDED.relation_type, {table}.relation_type),
        resolved_at = NOW(),
        run_id = EXCLUDED.run_id;
    """


def _table_exists(cursor, table: str) -> bool:
    cursor.execute("SELECT to_regclass(%s) IS NOT NULL;", (f"public.{table}",))
    row = cursor.fetchone()
    return bool(row and row[0])


def _column_types(cursor, table: str) -> Dict[str, str]:
    """column -> SQL type of a public table, in column order."""
    cursor.execute(
        """
        SELECT a.attname, format_type(a.atttypid, a.atttypmod)
        FROM pg_attribute a
        WHERE a.attrelid = %s::regclass AND a.attnum > 0 AND NOT a.attisdropped
        ORDER BY a.attnum;
        """,
        (f"public.{table}",),
    )
    return {row[0]: row[1] for row in cursor.fetchall()}


def _ensure_copy_of(cursor, source: str, target: str) -> List[str]:
    """
    Create `target` with `source`'s columns, keys and indexes if it is missing,
    and add any column `source` has gained since. Returns the columns added.
    Runs no ALTER when the columns already match (an ALTER takes a table lock
    even when it changes nothing; see utils.database.apply_schema_ddl).
    """
    if not _table_exists(cursor, source):
        return []
    if not _table_exists(cursor, target):
        cursor.execute(
            f"CREATE TABLE {target} (LIKE {source} INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING INDEXES);"
        )
        # LIKE copies the id default, which points at the source table's sequence.
        cols = _column_types(cursor, target)
        if "id" in cols:
            cursor.execute(f"CREATE SEQUENCE IF NOT EXISTS {target}_id_seq OWNED BY {target}.id;")
            cursor.execute(f"ALTER TABLE {target} ALTER COLUMN id SET DEFAULT nextval('{target}_id_seq');")
        for col in ("primary_paper_doi", "citing_paper_doi"):
            if col in cols:
                cursor.execute(
                    f"ALTER TABLE {target} ADD CONSTRAINT {target}_{col}_fkey "
                    f"FOREIGN KEY ({col}) REFERENCES papers(paper_doi) ON DELETE CASCADE;"
                )
    return _add_missing_columns(cursor, source, target)


def _add_missing_columns(cursor, source: str, target: str) -> List[str]:
    """Add to `target` (nullable, no default) each column `source` has and it lacks. Returns those added."""
    if not (_table_exists(cursor, source) and _table_exists(cursor, target)):
        return []
    have = _column_types(cursor, target)
    added: List[str] = []
    for col, col_type in _column_types(cursor, source).items():
        if col not in have:
            cursor.execute(f"ALTER TABLE {target} ADD COLUMN IF NOT EXISTS {col} {col_type};")
            added.append(f"{target}.{col}")
    return added


def ensure_tool_paper_tables(cursor, prefix: str, id_col: str) -> List[str]:
    """
    Create the archive's three tool-paper tables (idempotent).

    The citation and classification copies are made from the archive's primary
    tables, so call this after those exist; an archive whose mapping DAG has
    never run gets only the map table. Returns the tables created or changed.
    """
    map_table, cit_table, cls_table = tool_tables(prefix)
    changed: List[str] = []
    if _table_exists(cursor, "papers") and not _table_exists(cursor, map_table):
        cursor.execute(
            f"""
            CREATE TABLE {map_table} (
                id SERIAL PRIMARY KEY,
                {id_col} VARCHAR(255) NOT NULL,
                paper_doi TEXT NOT NULL,
                tool_label TEXT,
                doi_source TEXT,
                relation_type TEXT,
                resolved_at TIMESTAMPTZ DEFAULT NOW(),
                run_id TEXT,
                UNIQUE ({id_col}, paper_doi),
                FOREIGN KEY (paper_doi) REFERENCES papers(paper_doi) ON DELETE CASCADE
            );
            """
        )
        cursor.execute(f"CREATE INDEX {map_table}_paper_doi_idx ON {map_table}(paper_doi);")
        changed.append(map_table)
    # Every other column of the primary map too (the archive's dataset title,
    # citations_status / _checked_at / _error / _attempts), so a mapping moved
    # here by utils.tool_paper_cleanup keeps all of its fields.
    if _add_missing_columns(cursor, f"{prefix}_paper_map", map_table) and map_table not in changed:
        changed.append(map_table)
    for source, target in ((f"{prefix}_paper_citations", cit_table),
                           (f"{prefix}_paper_citation_classifications", cls_table)):
        existed = _table_exists(cursor, target)
        added = _ensure_copy_of(cursor, source, target)
        if (not existed and _table_exists(cursor, target)) or added:
            changed.append(target)
    return changed
