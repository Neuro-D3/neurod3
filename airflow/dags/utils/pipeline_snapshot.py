"""
Record the pipeline's totals per archive, so a change can be reported as
before / after: datasets by status, primary papers (by source), citation links
(edges), and classified pairs (by label, and how many came from an import).

Each call with --label stores one row per archive in `pipeline_snapshots`
(label, taken_at, archive, metrics JSONB) and prints it. Read-only otherwise.

    cd /opt/airflow/dags && python -m utils.pipeline_snapshot                        # print current totals
    cd /opt/airflow/dags && python -m utils.pipeline_snapshot --label before-x       # print and store
    cd /opt/airflow/dags && python -m utils.pipeline_snapshot --label after-x --once # store unless the label exists
    cd /opt/airflow/dags && python -m utils.pipeline_snapshot --json                 # every stored snapshot
"""

import argparse
import json
from typing import Any, Dict, List, Optional

from psycopg2.extras import Json

from utils.tool_papers import ARCHIVES

DDL = """
CREATE TABLE IF NOT EXISTS pipeline_snapshots (
    id SERIAL PRIMARY KEY,
    label TEXT NOT NULL,
    taken_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    archive TEXT NOT NULL,
    metrics JSONB NOT NULL
);
"""


def _existing(cursor, table: str) -> bool:
    cursor.execute("SELECT to_regclass(%s) IS NOT NULL;", (f"public.{table}",))
    row = cursor.fetchone()
    return bool(row and row[0])


def _one(cursor, sql: str) -> List[Any]:
    cursor.execute(sql)
    return list(cursor.fetchone())


def _pairs(cursor, sql: str) -> Dict[str, int]:
    cursor.execute(sql)
    return {str(k): int(n) for k, n in cursor.fetchall()}


def archive_metrics(cursor, prefix: str, id_col: str) -> Dict[str, Any]:
    """Totals for one archive; a table that does not exist counts as empty."""
    m: Dict[str, Any] = {
        "datasets_by_status": {}, "primary_paper_links": 0, "datasets_with_primary_paper": 0,
        "primary_papers_distinct": 0, "primary_by_source": {}, "tool_paper_links": 0,
        "citation_links": 0, "datasets_with_citation_links": 0, "tool_citation_links": 0,
        "classified_pairs": 0, "classified_by_label": {}, "classified_from_import": 0, "unclassified_attempts": {},
    }
    cursor.execute("SELECT 1 FROM information_schema.columns WHERE table_schema = 'public' "
                   "AND table_name = %s AND column_name = 'dataset_status';", (f"{prefix}_dataset",))
    if cursor.fetchone():
        m["datasets_by_status"] = _pairs(
            cursor, f"SELECT coalesce(dataset_status, 'unknown'), count(*) FROM {prefix}_dataset GROUP BY 1;")
    if _existing(cursor, f"{prefix}_paper_map"):
        m["primary_paper_links"], m["datasets_with_primary_paper"], m["primary_papers_distinct"] = _one(
            cursor, f"SELECT count(*), count(DISTINCT {id_col}), count(DISTINCT lower(paper_doi)) FROM {prefix}_paper_map;")
        m["primary_by_source"] = _pairs(
            cursor, f"SELECT coalesce(doi_source, 'unknown'), count(*) FROM {prefix}_paper_map GROUP BY 1;")
    if _existing(cursor, f"{prefix}_tool_paper_map"):
        m["tool_paper_links"] = _one(cursor, f"SELECT count(*) FROM {prefix}_tool_paper_map;")[0]
    if _existing(cursor, f"{prefix}_paper_citations"):
        m["citation_links"], m["datasets_with_citation_links"] = _one(
            cursor, f"SELECT count(*), count(DISTINCT {id_col}) FROM {prefix}_paper_citations;")
    if _existing(cursor, f"{prefix}_tool_paper_citations"):
        m["tool_citation_links"] = _one(cursor, f"SELECT count(*) FROM {prefix}_tool_paper_citations;")[0]
    cls = f"{prefix}_paper_citation_classifications"
    if _existing(cursor, cls):
        m["classified_by_label"] = _pairs(
            cursor, f"SELECT coalesce(classification, 'none'), count(*) FROM {cls} WHERE status = 'classified' GROUP BY 1;")
        m["classified_pairs"] = sum(m["classified_by_label"].values())
        m["classified_from_import"] = _one(
            cursor, f"SELECT count(*) FROM {cls} WHERE status = 'classified' AND run_id LIKE 'import:%';")[0]
        m["unclassified_attempts"] = _pairs(
            cursor, f"SELECT coalesce(status, 'none'), count(*) FROM {cls} "
                    f"WHERE status IS DISTINCT FROM 'classified' GROUP BY 1;")
    return m


def current_metrics(cursor) -> Dict[str, Dict[str, Any]]:
    return {prefix: archive_metrics(cursor, prefix, id_col) for prefix, id_col in ARCHIVES}


def record(cursor, label: str, *, once: bool = False) -> Optional[Dict[str, Dict[str, Any]]]:
    """Store the current totals under `label`; with `once`, None if that label is already stored."""
    cursor.execute(DDL)
    if once:
        cursor.execute("SELECT 1 FROM pipeline_snapshots WHERE label = %s LIMIT 1;", (label,))
        if cursor.fetchone():
            return None
    metrics = current_metrics(cursor)
    for archive, m in metrics.items():
        cursor.execute("INSERT INTO pipeline_snapshots (label, archive, metrics) VALUES (%s, %s, %s);",
                       (label, archive, Json(m)))
    return metrics


def stored(cursor) -> List[Dict[str, Any]]:
    cursor.execute(DDL)
    cursor.execute("SELECT label, taken_at, archive, metrics FROM pipeline_snapshots ORDER BY taken_at, id;")
    return [{"label": label, "taken_at": taken_at.isoformat(), "archive": archive, "metrics": metrics}
            for label, taken_at, archive, metrics in cursor.fetchall()]


def _print(metrics: Dict[str, Dict[str, Any]]) -> None:
    print(f"{'':<12}{'with paper':>11}{'no paper':>10}{'primary':>9}{'edges':>9}{'classified':>12}{'imported':>10}")
    for archive, m in metrics.items():
        print(f"{archive:<12}{m['datasets_with_primary_paper']:>11,}{m['datasets_by_status'].get('no_paper', 0):>10,}"
              f"{m['primary_paper_links']:>9,}{m['citation_links']:>9,}{m['classified_pairs']:>12,}"
              f"{m['classified_from_import']:>10,}")


def main(argv: Optional[List[str]] = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--label", help="store the totals under this label")
    parser.add_argument("--once", action="store_true", help="with --label: do nothing if the label is already stored")
    parser.add_argument("--json", action="store_true", help="print every stored snapshot as JSON")
    args = parser.parse_args(argv)

    from utils.database import get_db_connection

    with get_db_connection() as conn:
        cursor = conn.cursor()
        if args.json:
            print(json.dumps(stored(cursor)))
            conn.commit()
            return
        if args.label:
            metrics = record(cursor, args.label, once=args.once)
            conn.commit()
            if metrics is None:
                print(f"snapshot '{args.label}' is already stored")
                return
            print(f"snapshot '{args.label}' stored")
        else:
            metrics = current_metrics(cursor)
        _print(metrics)


if __name__ == "__main__":
    main()
