"""
Move tool and specification papers out of the primary-paper tables.

Paper mapping used to store any DOI in a dataset's README as a primary paper,
so MNE-BIDS, EEG-BIDS and the like became the primary paper of dozens of
OpenNeuro datasets. Mapping now keeps them apart (utils/tool_papers.py); this
moves the rows stored before that. Nothing is deleted: each mapping, citation
link and classification for a DOI on the tool list moves to the archive's
`*_tool_paper_*` table with the same columns.

A dataset left with no primary paper gets `papers` reset to NULL, so the next
mapping run resolves it again (and tries a title search for its real paper).

    cd /opt/airflow/dags && python -m utils.tool_paper_cleanup          # list only
    cd /opt/airflow/dags && python -m utils.tool_paper_cleanup --apply  # move
    cd /opt/airflow/dags && python -m utils.tool_paper_cleanup --remap-json  # datasets to re-map

Re-running after --apply finds nothing and changes nothing. On staging,
deploy/gcp/staging/tool-paper-cleanup.sh runs all of it and triggers the re-map.
"""

import argparse
from collections import defaultdict
from typing import Dict, List, Optional, Tuple

from utils.tool_papers import ARCHIVES, ensure_tool_paper_tables, tool_paper_dois, tool_paper_label, tool_tables

# (archive prefix, dataset id column, dataset id, DOI as stored)
Row = Tuple[str, str, str, str]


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


def find_tool_mappings(cursor) -> List[Row]:
    """Every primary-paper mapping whose DOI is on the tool list."""
    found: List[Row] = []
    for prefix, id_col in ARCHIVES:
        if not _existing(cursor, f"{prefix}_paper_map"):
            continue
        cursor.execute(
            f"SELECT {id_col}, paper_doi FROM {prefix}_paper_map "
            f"WHERE lower(paper_doi) = ANY(%s) ORDER BY {id_col}, paper_doi;",
            (tool_paper_dois(),),
        )
        found += [(prefix, id_col, str(ds), doi) for ds, doi in cursor.fetchall()]
    return found


def count_rows(cursor, rows: List[Row]) -> Dict[str, int]:
    """Citation links and classifications that --apply would move, and datasets left without a primary paper."""
    counts = {"mappings": len(rows), "citations": 0, "classifications": 0, "datasets": 0, "datasets_left_without_primary": 0}
    by_archive: Dict[Tuple[str, str], List[Row]] = defaultdict(list)
    for row in rows:
        by_archive[(row[0], row[1])].append(row)
    for (prefix, id_col), archive_rows in by_archive.items():
        for table, key in ((f"{prefix}_paper_citations", "citations"),
                           (f"{prefix}_paper_citation_classifications", "classifications")):
            if _existing(cursor, table):
                for _, _, ds, doi in archive_rows:
                    cursor.execute(f"SELECT count(*) FROM {table} WHERE {id_col} = %s AND primary_paper_doi = %s;", (ds, doi))
                    counts[key] += cursor.fetchone()[0]
        datasets = sorted({r[2] for r in archive_rows})
        counts["datasets"] += len(datasets)
        cursor.execute(
            f"SELECT count(*) FROM (SELECT {id_col} FROM {prefix}_paper_map WHERE {id_col} = ANY(%s) "
            f"GROUP BY {id_col} HAVING bool_and(lower(paper_doi) = ANY(%s))) x;",
            (datasets, tool_paper_dois()),
        )
        counts["datasets_left_without_primary"] += cursor.fetchone()[0]
    return counts


def _move(cursor, source: str, target: str, id_col: str, dataset_id: str, doi: str) -> int:
    """Copy one (dataset, primary DOI)'s rows from `source` to `target`, then delete them from `source`."""
    if not _existing(cursor, source):
        return 0
    target_cols = set(_columns(cursor, target))
    cols = [c for c in _columns(cursor, source) if c != "id" and c in target_cols]
    col_list = ", ".join(cols)
    cursor.execute(
        f"INSERT INTO {target} ({col_list}) SELECT {col_list} FROM {source} "
        f"WHERE {id_col} = %s AND primary_paper_doi = %s "
        f"ON CONFLICT ({id_col}, primary_paper_doi, citing_paper_doi) DO NOTHING;",
        (dataset_id, doi),
    )
    cursor.execute(f"DELETE FROM {source} WHERE {id_col} = %s AND primary_paper_doi = %s;", (dataset_id, doi))
    return cursor.rowcount


def move_tool_papers(cursor, rows: List[Row]) -> Dict[str, int]:
    """Move each tool mapping, its citation links and its classifications to the tool tables."""
    moved = {"mappings": 0, "citations": 0, "classifications": 0, "datasets_reset": 0}
    by_archive: Dict[Tuple[str, str], List[Row]] = defaultdict(list)
    for row in rows:
        by_archive[(row[0], row[1])].append(row)

    for (prefix, id_col), archive_rows in by_archive.items():
        ensure_tool_paper_tables(cursor, prefix, id_col)
        map_table, cit_table, cls_table = tool_tables(prefix)
        for _, _, dataset_id, doi in archive_rows:
            moved["classifications"] += _move(cursor, f"{prefix}_paper_citation_classifications", cls_table,
                                              id_col, dataset_id, doi)
            moved["citations"] += _move(cursor, f"{prefix}_paper_citations", cit_table, id_col, dataset_id, doi)
            cursor.execute(
                f"""
                INSERT INTO {map_table} ({id_col}, paper_doi, tool_label, doi_source, relation_type, resolved_at, run_id)
                SELECT {id_col}, paper_doi, %s, doi_source, relation_type, resolved_at, run_id
                FROM {prefix}_paper_map WHERE {id_col} = %s AND paper_doi = %s
                ON CONFLICT ({id_col}, paper_doi) DO NOTHING;
                """,
                (tool_paper_label(doi), dataset_id, doi),
            )
            cursor.execute(f"DELETE FROM {prefix}_paper_map WHERE {id_col} = %s AND paper_doi = %s;", (dataset_id, doi))
            moved["mappings"] += cursor.rowcount

        # `papers` counts primary papers only. NULL (not 0) for a dataset left
        # with none: 0 means "tried, no paper" and later runs skip it.
        dataset_table = f"{prefix}_dataset"
        if _existing(cursor, dataset_table) and "papers" in _columns(cursor, dataset_table):
            cursor.execute(
                f"""
                UPDATE {dataset_table} d
                SET papers = NULLIF((SELECT count(*) FROM {prefix}_paper_map m WHERE m.{id_col} = d.dataset_id), 0)
                WHERE d.dataset_id = ANY(%s);
                """,
                (sorted({r[2] for r in archive_rows}),),
            )
            cursor.execute(
                f"SELECT count(*) FROM {dataset_table} WHERE dataset_id = ANY(%s) AND papers IS NULL;",
                (sorted({r[2] for r in archive_rows}),),
            )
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

    if args.remap_json:
        import json

        with get_db_connection() as conn:
            print(json.dumps(datasets_to_remap(conn.cursor())))
        return

    with get_db_connection() as conn:
        cursor = conn.cursor()
        rows = find_tool_mappings(cursor)
        per_doi: Dict[Tuple[str, str], int] = defaultdict(int)
        for prefix, _, _, doi in rows:
            per_doi[(prefix, doi)] += 1
        for (prefix, doi), n in sorted(per_doi.items(), key=lambda kv: -kv[1]):
            print(f"{prefix:<10} {doi:<36} {tool_paper_label(doi):<36} {n} dataset(s)")
        print("found:", count_rows(cursor, rows))
        if args.apply and rows:
            print("moved:", move_tool_papers(cursor, rows))
            conn.commit()
        elif rows:
            print("list only; run with --apply to move")
        else:
            print("nothing to move")


if __name__ == "__main__":
    main()
