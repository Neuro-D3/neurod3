"""
Import paper-reuse classifications made elsewhere (Ben's run) into our DANDI
classification tables.

Ben's caches hold one JSON file per (paper, dandiset), written by the same
classifier we run (utils/classify_fulltext_reuse.py), with the same fields:

    .fulltext_classification_cache/<citing doi>__<dandiset>.json   mode "citing"
    .fulltext_direct_cache/<paper doi>__<dandiset>.json             mode "direct"

They do not say which of the dataset's primary papers a citing paper cites, so
an entry is attached to the citation links (edges) we already have:

- citing: every edge of that dandiset whose citing paper is the entry's DOI,
  in dandi_paper_citations, or in dandi_tool_paper_citations when the cited
  paper is a tool / specification paper
- direct: the (primary paper, primary paper) pair, when the entry's DOI is one
  of that dandiset's primary papers (dandi_paper_citations only: like the
  classification DAG, a tool paper is never the dataset's own paper)

An entry with no such edge is counted as no_edge and left out; a later run,
after paper mapping has found more edges, attaches it then.

A direct entry for a paper we only have as citing the dandiset is counted as
direct_not_primary and left out. Direct mode asks another question (does this
paper, which names the dataset, reuse it or is it the dataset's own paper?)
than the citing classification of that edge, and PRIMARY is not a citing
label; the citing-mode entry for the same paper, when Ben's cache has one, is
imported instead, and the DAG classifies the rest in citing mode.

Ours is never replaced when it is a current judgement (status classified,
same prompt version and model as our classifier now). Everything the
classification DAG would redo anyway is filled: no row, a failed or
no-full-text attempt, or a judgement from another prompt version or model.
Entries from another prompt version or model than ours are skipped, so the
DAG classifies those pairs itself. Imported rows keep Ben's model, prompt
version, provider and cost, and get run_id "import:<name>" (default
import:ben-classification-cache) to tell them apart from ours.

Re-running finds nothing left to do. Lists by default; --apply writes. The
caches are data, not code: never commit them.

    cd /opt/airflow/dags && python -m utils.import_classifications /path/to/classification_caches            # list
    cd /opt/airflow/dags && python -m utils.import_classifications /path/to/classification_caches --apply    # import
"""

import argparse
import json
from collections import Counter, defaultdict
from pathlib import Path
from typing import Callable, Dict, List, Optional, Tuple

from psycopg2.extras import Json

from utils.classify_fulltext_reuse import DEFAULT_MODEL, LABELS_FOR_MODE, MODE_CITING, MODE_DIRECT, PROMPT_VERSION

# Per-entry outcomes. "imported" and "kept_ours" count entries; rows written
# (an entry can fill several edges, one per primary paper) are counted apart.
OUTCOMES = (
    "imported", "kept_ours", "no_edge", "other_prompt_or_model",
    "direct_not_primary", "macos_junk", "unreadable", "error_entry",
)
CACHE_DIRS = (".fulltext_classification_cache", ".fulltext_direct_cache")

STATUS_CLASSIFIED = "classified"
# Statuses that hold no judgement (paper_reuse_classification._NON_RESULT_STATUSES).
NON_RESULT_STATUSES = ("error", "placeholder", "no_full_text", "dry_run")

# (citations table, classifications table) for DANDI primary and tool papers.
TABLES = (
    ("dandi_paper_citations", "dandi_paper_citation_classifications"),
    ("dandi_tool_paper_citations", "dandi_tool_paper_citation_classifications"),
)
ID_COL = "dandi_id"

Edge = Tuple[str, str, str]  # (classifications table, primary doi, citing doi), DOIs as stored


def _entries(source: Path) -> List[Path]:
    """The JSON files of Ben's caches: the known subfolders of `source`, or `source` itself."""
    folders = [source / d for d in CACHE_DIRS if (source / d).is_dir()] or [source]
    return sorted(p for folder in folders for p in folder.iterdir() if p.is_file())


def _table_exists(cursor, table: str) -> bool:
    cursor.execute("SELECT to_regclass(%s) IS NOT NULL;", (f"public.{table}",))
    return bool(cursor.fetchone()[0])


def _load_edges(cursor) -> Tuple[Dict, Dict]:
    """
    Our DANDI edges, keyed for lookup by (dandiset, lowercased DOI):
    citing[(ds, citing doi)] and direct[(ds, primary doi)] -> [Edge, ...].
    """
    citing: Dict[Tuple[str, str], List[Edge]] = defaultdict(list)
    direct: Dict[Tuple[str, str], List[Edge]] = defaultdict(list)
    primary_cls_table = TABLES[0][1]
    for cit_table, cls_table in TABLES:
        if not (_table_exists(cursor, cit_table) and _table_exists(cursor, cls_table)):
            continue
        cursor.execute(f"SELECT {ID_COL}, primary_paper_doi, citing_paper_doi FROM {cit_table};")
        for ds, primary, cited_by in cursor.fetchall():
            citing[(ds, cited_by.lower())].append((cls_table, primary, cited_by))
            if cls_table != primary_cls_table:
                continue  # no direct (primary) pairs for tool papers, as in the DAG
            pair = (cls_table, primary, primary)
            if pair not in direct[(ds, primary.lower())]:
                direct[(ds, primary.lower())].append(pair)
    return citing, direct


def _load_current(cursor) -> Dict[Tuple[str, str, str, str], bool]:
    """(table, dandiset, primary, citing) -> True when our row is a current judgement."""
    current = {}
    for _cit, cls_table in TABLES:
        if not _table_exists(cursor, cls_table):
            continue
        cursor.execute(
            f"SELECT {ID_COL}, primary_paper_doi, citing_paper_doi, status, prompt_version, classification_model "
            f"FROM {cls_table};"
        )
        for ds, primary, cited_by, status, pv, model in cursor.fetchall():
            current[(cls_table, ds, primary, cited_by)] = (
                status not in NON_RESULT_STATUSES and status is not None
                and pv == PROMPT_VERSION and model == DEFAULT_MODEL
            )
    return current


def _without_nul(value):
    """Postgres TEXT and JSONB cannot hold NUL characters; some quotes carry them."""
    if isinstance(value, str):
        return value.replace("\x00", "")
    if isinstance(value, list):
        return [_without_nul(v) for v in value]
    if isinstance(value, dict):
        return {k: _without_nul(v) for k, v in value.items()}
    return value


def _parse(path: Path) -> Tuple[str, Optional[dict]]:
    """(outcome, entry): the entry when it is a usable classification, else why not."""
    if path.name.startswith("._"):
        return "macos_junk", None
    if path.suffix != ".json":
        return "unreadable", None
    try:
        with open(path, "r", encoding="utf-8") as f:
            entry = json.load(f)
    except (OSError, ValueError):
        return "unreadable", None
    if not isinstance(entry, dict):
        return "unreadable", None
    entry = _without_nul(entry)
    ds, doi, mode = entry.get("dandiset_id"), entry.get("citing_doi") or entry.get("paper_doi"), entry.get("mode")
    if not (isinstance(ds, str) and ds.strip() and isinstance(doi, str) and doi.strip()
            and mode in (MODE_CITING, MODE_DIRECT)):
        return "unreadable", None
    if entry.get("error") or entry.get("classification") not in LABELS_FOR_MODE.get(mode, ()):
        return "error_entry", None
    if entry.get("prompt_version") != PROMPT_VERSION or entry.get("model") != DEFAULT_MODEL:
        return "other_prompt_or_model", None
    entry["dandiset_id"], entry["_doi"] = ds.strip(), doi.strip().lower()
    return "ok", entry


def _row(entry: dict, run_id: str) -> dict:
    usage = entry.get("usage")
    return {
        "classification": entry["classification"],
        "confidence": entry.get("confidence"),
        "reasoning": entry.get("reasoning"),
        "classification_model": entry["model"],
        "status": STATUS_CLASSIFIED,
        "run_id": run_id,
        "prompt_version": entry["prompt_version"],
        "mode": entry["mode"],
        "reuse_type": entry.get("reuse_type"),
        "reuse_type_other": entry.get("reuse_type_other"),
        "reused_modalities": Json(entry.get("reused_modalities") or []),
        "reused_dandi_hosted": entry.get("reused_dandi_hosted"),
        "reused_neurophysiology": entry.get("reused_neurophysiology"),
        "same_lab": entry.get("same_lab"),
        "same_lab_confidence": entry.get("same_lab_confidence"),
        "source_archive": entry.get("source_archive"),
        "evidence_quotes": Json(entry.get("evidence_quotes") or []),
        "source_quotes": Json(entry.get("source_quotes") or []),
        "quote_warnings": Json(entry.get("quote_warnings") or []),
        "hallucinated_quote_count": entry.get("hallucinated_quote_count") or 0,
        "error_kind": None,
        "usage": Json(usage) if isinstance(usage, dict) else None,
        "input_chars": entry.get("input_chars"),
        "truncation": Json(entry["truncation"]) if entry.get("truncation") is not None else None,
        "provider": entry.get("provider"),
    }


_COLUMNS = (
    "classification", "confidence", "reasoning", "classification_model", "status", "run_id",
    "prompt_version", "mode", "reuse_type", "reuse_type_other", "reused_modalities",
    "reused_dandi_hosted", "reused_neurophysiology", "same_lab", "same_lab_confidence", "source_archive",
    "evidence_quotes", "source_quotes", "quote_warnings", "hallucinated_quote_count",
    "error_kind", "usage", "input_chars", "truncation", "provider",
)


def _upsert_sql(table: str) -> str:
    # The WHERE repeats _load_current's rule in the database, so a row the
    # classification DAG writes while the import runs is not replaced either.
    non_result = ", ".join(f"'{s}'" for s in NON_RESULT_STATUSES)
    return f"""
        INSERT INTO {table} ({ID_COL}, primary_paper_doi, citing_paper_doi, classified_at, {", ".join(_COLUMNS)})
        VALUES (%(ds)s, %(primary)s, %(citing)s, NOW(), {", ".join(f"%({c})s" for c in _COLUMNS)})
        ON CONFLICT ({ID_COL}, primary_paper_doi, citing_paper_doi) DO UPDATE SET
            classified_at = EXCLUDED.classified_at,
            {", ".join(f"{c} = EXCLUDED.{c}" for c in _COLUMNS)}
        WHERE {table}.status IS NULL
           OR {table}.status IN ({non_result})
           OR {table}.prompt_version IS DISTINCT FROM {PROMPT_VERSION}
           OR {table}.classification_model IS DISTINCT FROM '{DEFAULT_MODEL}';
    """


def import_classifications(
    source: Path,
    conn,
    *,
    apply: bool = False,
    run_id: str = "import:ben-classification-cache",
    label: Optional[str] = None,
    report: Callable[[str], None] = print,
    step_percent: int = 5,
    commit_every: int = 500,
) -> Dict[str, int]:
    """
    Import Ben's caches under `source` through `conn`; returns a count per
    outcome (OUTCOMES) plus "rows" (rows written, or that would be). Without
    `apply`, counts what would happen and writes nothing.
    """
    label = label or str(source)
    files = _entries(source)
    total = len(files)
    counts: Counter = Counter({k: 0 for k in OUTCOMES + ("rows",)})
    cursor = conn.cursor()
    citing_edges, direct_edges = _load_edges(cursor)
    current = _load_current(cursor)
    next_report = step_percent

    def progress(done: int) -> None:
        nonlocal next_report
        pct = 100 if total == 0 else done * 100 // total
        if pct < next_report and done != total:
            return
        while next_report <= pct:
            next_report += step_percent
        report(
            f"Iterated through {pct}% of {label} ({done:,} of {total:,} files): "
            f"{counts['imported']:,} {'imported' if apply else 'to import'} "
            f"({counts['rows']:,} rows), {counts['kept_ours']:,} kept ours, "
            f"{counts['no_edge']:,} with no edge yet"
        )

    for done, path in enumerate(files, start=1):
        outcome, entry = _parse(path)
        if entry is not None:
            ds = entry["dandiset_id"]
            edges = (citing_edges if entry["mode"] == MODE_CITING else direct_edges).get((ds, entry["_doi"]), [])
            todo = [e for e in edges if not current.get((e[0], ds, e[1], e[2]), False)]
            if not edges:
                cites = entry["mode"] == MODE_DIRECT and (ds, entry["_doi"]) in citing_edges
                outcome = "direct_not_primary" if cites else "no_edge"
            elif not todo:
                outcome = "kept_ours"
            else:
                outcome = "imported"
                written = len(todo)
                if apply:
                    row = _row(entry, run_id)
                    written = 0
                    for table, primary, cited_by in todo:
                        cursor.execute(_upsert_sql(table), {"ds": ds, "primary": primary, "citing": cited_by, **row})
                        written += cursor.rowcount
                        current[(table, ds, primary, cited_by)] = True
                    if written == 0:  # the DAG got there first
                        outcome = "kept_ours"
                counts["rows"] += written
        counts[outcome] += 1
        if apply and done % commit_every == 0:
            conn.commit()
        progress(done)
    if apply:
        conn.commit()
    if total == 0:
        progress(0)
    return dict(counts)


def main(argv: Optional[List[str]] = None) -> None:
    from utils.database import ensure_paper_reuse_classification_columns, get_db_connection

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("source", type=Path, help="folder of Ben's caches (holding .fulltext_classification_cache and .fulltext_direct_cache)")
    parser.add_argument("--apply", action="store_true", help="write (default: list only)")
    parser.add_argument("--name", default="ben-classification-cache", help="run_id is import:<name> (default: %(default)s)")
    parser.add_argument("--label", default=None, help="name for the progress lines (default: the source path)")
    args = parser.parse_args(argv)

    if not args.source.is_dir():
        raise SystemExit(f"ERROR: {args.source} is not a folder")
    print(f"{'Importing' if args.apply else 'Listing (no writes)'}: {args.source} -> DANDI classification tables "
          f"(prompt version {PROMPT_VERSION}, model {DEFAULT_MODEL})", flush=True)
    with get_db_connection() as conn:
        if args.apply:
            ensure_paper_reuse_classification_columns(conn.cursor())
            conn.commit()
        counts = import_classifications(args.source, conn, apply=args.apply, run_id=f"import:{args.name}",
                                        label=args.label, report=lambda line: print(line, flush=True))
    print("result:", json.dumps(counts))
    if not args.apply:
        print("list only; run with --apply to import")


if __name__ == "__main__":
    main()
