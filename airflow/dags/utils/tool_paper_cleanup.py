"""
Move tool and specification papers out of the primary-paper tables.

Paper mapping used to store any DOI in a dataset's README as a primary paper,
so MNE-BIDS, EEG-BIDS and the like became the primary paper of dozens of
OpenNeuro datasets. Mapping now keeps them apart (utils/tool_papers.py); this
moves the rows stored before that. Nothing is deleted: every mapping, citation
link and classification whose primary DOI is on the tool list moves to the
archive's `*_tool_paper_*` table, with all of its columns.

Rows are found by DOI in each table on its own, so citation links or labels a
run wrote after its mapping was moved are caught by the next run of this.
Each table moves in one statement (DELETE ... RETURNING feeding the INSERT),
so a row written meanwhile is either moved or left for the next run, never
lost. If the tool table already holds a row with the same key, nothing is
moved and the run stops: compare the two by hand.

A dataset whose tool mapping moved and that has no primary paper left gets
`papers` reset to NULL, so the next mapping run resolves it again (and tries a
title search for its real paper).

    cd /opt/airflow/dags && python -m utils.tool_paper_cleanup               # list only
    cd /opt/airflow/dags && python -m utils.tool_paper_cleanup --apply       # move
    cd /opt/airflow/dags && python -m utils.tool_paper_cleanup --remap-json  # datasets to re-map

Re-running after --apply finds nothing and changes nothing. On staging,
deploy/gcp/staging/tool-paper-cleanup.sh runs all of it and triggers the re-map.
"""

import argparse
import json
from typing import Dict, List, Optional, Tuple

from utils.tool_papers import ARCHIVES, ensure_tool_paper_tables, tool_paper_dois, tool_paper_label, tool_tables


class ToolPaperConflict(RuntimeError):
    """The tool table already has rows with the same key as rows to move."""


def _existing(cursor, table: str) -> bool:
    cursor.execute("SELECT to_regclass(%s) IS NOT NULL;", (f"public.{table}",))
    row = cursor.fetchone()
    return bool(row and row[0])


def _columns(cursor, table: str) -> List[str]:
    cursor.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema = 'public' AND table_name = %s ORDER BY ordinal_position;",
        (table,),
    )
    return [r[0] for r in cursor.fetchall()]


def _sources(prefix: str, id_col: str) -> List[Tuple[str, str, str, str, Tuple[str, ...]]]:
    """
    (kind, primary table, tool table, DOI column, key columns) per table, in
    move order: labels, then citation links, then the mapping.
    """
    map_table, cit_table, cls_table = tool_tables(prefix)
    citation_key = (id_col, "primary_paper_doi", "citing_paper_doi")
    return [
        ("classifications", f"{prefix}_paper_citation_classifications", cls_table, "primary_paper_doi", citation_key),
        ("citations", f"{prefix}_paper_citations", cit_table, "primary_paper_doi", citation_key),
        ("mappings", f"{prefix}_paper_map", map_table, "paper_doi", (id_col, "paper_doi")),
    ]


def find_tool_rows(cursor) -> Dict[str, Dict[str, int]]:
    """Per archive prefix, how many primary-table rows have a tool DOI: {prefix: {kind: n}}."""
    found: Dict[str, Dict[str, int]] = {}
    for prefix, id_col in ARCHIVES:
        counts: Dict[str, int] = {}
        for kind, source, _, doi_col, _ in _sources(prefix, id_col):
            if _existing(cursor, source):
                cursor.execute(f"SELECT count(*) FROM {source} WHERE lower({doi_col}) = ANY(%s);", (tool_paper_dois(),))
                counts[kind] = cursor.fetchone()[0]
        if any(counts.values()):
            found[prefix] = counts
    return found


def mappings_per_doi(cursor) -> List[Tuple[str, str, int]]:
    """(archive prefix, DOI as stored, datasets) for every tool DOI mapped as a primary paper."""
    out: List[Tuple[str, str, int]] = []
    for prefix, _ in ARCHIVES:
        if _existing(cursor, f"{prefix}_paper_map"):
            cursor.execute(
                f"SELECT paper_doi, count(*) FROM {prefix}_paper_map WHERE lower(paper_doi) = ANY(%s) "
                f"GROUP BY paper_doi ORDER BY count(*) DESC, paper_doi;",
                (tool_paper_dois(),),
            )
            out += [(prefix, doi, n) for doi, n in cursor.fetchall()]
    return out


def _conflicts(cursor, source: str, target: str, doi_col: str, key: Tuple[str, ...]) -> List[tuple]:
    """Keys of rows to move that the tool table already has (at most 10)."""
    on = " AND ".join(f"t.{c} = s.{c}" for c in key)
    cursor.execute(
        f"SELECT {', '.join('s.' + c for c in key)} FROM {source} s JOIN {target} t ON {on} "
        f"WHERE lower(s.{doi_col}) = ANY(%s) LIMIT 10;",
        (tool_paper_dois(),),
    )
    return cursor.fetchall()


def _move(cursor, source: str, target: str, doi_col: str, key: Tuple[str, ...]) -> int:
    """
    Move every row of `source` with a tool DOI to `target` in one statement.
    Raises ToolPaperConflict (before changing anything, or by failing the
    statement's count check) if `target` already has one of their keys.
    """
    conflicts = _conflicts(cursor, source, target, doi_col, key)
    if conflicts:
        raise ToolPaperConflict(
            f"{target} already has {'at least ' if len(conflicts) == 10 else ''}{len(conflicts)} row(s) "
            f"with the same {', '.join(key)} as rows in {source}: {conflicts}. Nothing was moved; "
            f"compare the two rows and remove the one to drop, then run this again."
        )
    target_cols = set(_columns(cursor, target))
    cols = ", ".join(c for c in _columns(cursor, source) if c != "id" and c in target_cols)
    cursor.execute(
        f"""
        WITH moved AS (
            DELETE FROM {source} WHERE lower({doi_col}) = ANY(%s) RETURNING {cols}
        ), inserted AS (
            INSERT INTO {target} ({cols}) SELECT {cols} FROM moved
            ON CONFLICT ({', '.join(key)}) DO NOTHING RETURNING 1
        )
        SELECT (SELECT count(*) FROM moved), (SELECT count(*) FROM inserted);
        """,
        (tool_paper_dois(),),
    )
    moved, inserted = cursor.fetchone()
    if moved != inserted:
        # A conflicting row appeared after the check above. Raising leaves the
        # transaction uncommitted, so nothing is lost.
        raise ToolPaperConflict(f"{moved - inserted} row(s) of {source} conflict with rows written to {target} "
                                f"meanwhile. Nothing was committed; run this again.")
    return moved


def move_tool_papers(cursor) -> Dict[str, int]:
    """
    Move every tool-DOI row out of the primary tables, then reset `papers` for
    the datasets whose tool mapping moved. Leaves the transaction to the
    caller; on ToolPaperConflict, roll back.
    """
    moved = {"mappings": 0, "citations": 0, "classifications": 0, "datasets_reset": 0}
    for prefix, id_col in ARCHIVES:
        if not _existing(cursor, f"{prefix}_paper_map"):
            continue
        ensure_tool_paper_tables(cursor, prefix, id_col)
        map_table = tool_tables(prefix)[0]
        cursor.execute(
            f"SELECT DISTINCT {id_col} FROM {prefix}_paper_map WHERE lower(paper_doi) = ANY(%s);",
            (tool_paper_dois(),),
        )
        datasets = sorted(str(r[0]) for r in cursor.fetchall())

        for kind, source, target, doi_col, key in _sources(prefix, id_col):
            if _existing(cursor, source) and _existing(cursor, target):
                moved[kind] += _move(cursor, source, target, doi_col, key)

        # The primary map has no tool_label; fill it for the rows just moved.
        cursor.execute(f"SELECT DISTINCT paper_doi FROM {map_table} WHERE tool_label IS NULL;")
        for (doi,) in cursor.fetchall():
            label = tool_paper_label(doi)
            if label:
                cursor.execute(f"UPDATE {map_table} SET tool_label = %s WHERE paper_doi = %s AND tool_label IS NULL;",
                               (label, doi))

        # `papers` counts primary papers only. NULL (not 0) for a dataset left
        # with none: 0 means "tried, no paper" and later runs skip it.
        dataset_table = f"{prefix}_dataset"
        if datasets and _existing(cursor, dataset_table) and "papers" in _columns(cursor, dataset_table):
            cursor.execute(
                f"""
                UPDATE {dataset_table} d
                SET papers = NULLIF((SELECT count(*) FROM {prefix}_paper_map m WHERE m.{id_col} = d.dataset_id), 0)
                WHERE d.dataset_id = ANY(%s);
                """,
                (datasets,),
            )
            cursor.execute(f"SELECT count(*) FROM {dataset_table} WHERE dataset_id = ANY(%s) AND papers IS NULL;",
                           (datasets,))
            moved["datasets_reset"] += cursor.fetchone()[0]
    return moved


def datasets_to_remap(cursor) -> Dict[str, List[str]]:
    """
    Per archive prefix, the datasets waiting for a re-map: a tool paper mapped
    and `papers` still NULL (no primary paper, not yet tried again). A mapping
    run sets `papers` to the primary count, or 0 when it finds none, so a
    dataset drops off this list once it has been re-mapped.
    """
    out: Dict[str, List[str]] = {}
    for prefix, id_col in ARCHIVES:
        map_table = tool_tables(prefix)[0]
        dataset_table = f"{prefix}_dataset"
        if not (_existing(cursor, map_table) and _existing(cursor, dataset_table)):
            continue
        if "papers" not in _columns(cursor, dataset_table):
            continue
        cursor.execute(
            f"SELECT DISTINCT d.dataset_id FROM {dataset_table} d "
            f"JOIN {map_table} t ON t.{id_col} = d.dataset_id "
            f"WHERE d.papers IS NULL ORDER BY d.dataset_id;"
        )
        ids = [str(r[0]) for r in cursor.fetchall()]
        if ids:
            out[prefix] = ids
    return out


def main(argv: Optional[List[str]] = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--apply", action="store_true", help="move what is found (default: list only)")
    parser.add_argument("--remap-json", action="store_true",
                        help="print only the datasets waiting for a re-map, as JSON {archive: [ids]}")
    args = parser.parse_args(argv)

    from utils.database import get_db_connection

    with get_db_connection() as conn:
        cursor = conn.cursor()
        if args.remap_json:
            print(json.dumps(datasets_to_remap(cursor)))
            return

        for prefix, doi, n in mappings_per_doi(cursor):
            print(f"{prefix:<10} {doi:<36} {tool_paper_label(doi):<36} {n} dataset(s)")
        found = find_tool_rows(cursor)
        for prefix, counts in found.items():
            print(f"{prefix:<10} rows with a tool DOI: {counts}")
        if not found:
            print("nothing to move")
            return
        if not args.apply:
            print("list only; run with --apply to move")
            return
        try:
            result = move_tool_papers(cursor)
        except ToolPaperConflict as e:
            conn.rollback()
            raise SystemExit(f"ERROR: {e}")
        conn.commit()
        print("moved:", result)


if __name__ == "__main__":
    main()
