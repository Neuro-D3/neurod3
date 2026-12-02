"""
utils.tool_paper_cleanup against a real Postgres: a throwaway database made
for the test (never dag_data). Skipped when no Postgres is reachable (run it
inside the local Airflow containers).

Covers the PR #112 review points: every column moves with its row, rows with a
tool DOI are found even without a mapping, and a key already in the tool table
stops the move with nothing changed.
"""

import os
import uuid

import pytest

psycopg2 = pytest.importorskip("psycopg2")

from utils import tool_paper_cleanup as C
from utils.environment import get_database_config

MNE_BIDS = "10.21105/joss.01896"
REAL = "10.1016/j.neuroimage.2020.117001"


def _connect(dbname=None):
    cfg = get_database_config()
    return psycopg2.connect(host=cfg["host"], port=cfg["port"], user=cfg["user"], password=cfg["password"],
                            dbname=dbname or cfg["database"], connect_timeout=3)


@pytest.fixture
def db():
    try:
        admin = _connect()
    except Exception as e:  # no Postgres here
        pytest.skip(f"no Postgres: {e}")
    admin.autocommit = True
    name = f"tool_cleanup_test_{uuid.uuid4().hex[:8]}"
    admin.cursor().execute(f"CREATE DATABASE {name};")
    conn = _connect(name)
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE papers (paper_doi TEXT PRIMARY KEY);
        CREATE TABLE openneuro_dataset (dataset_id TEXT PRIMARY KEY, papers INT);
        CREATE TABLE openneuro_paper_map (
            id SERIAL PRIMARY KEY, openneuro_id VARCHAR(255) NOT NULL, openneuro_title TEXT,
            paper_doi TEXT NOT NULL REFERENCES papers(paper_doi), doi_source TEXT, relation_type TEXT,
            resolved_at TIMESTAMPTZ DEFAULT NOW(), run_id TEXT,
            citations_status TEXT, citations_checked_at TIMESTAMPTZ, citations_error TEXT,
            citations_attempts INT NOT NULL DEFAULT 0,
            UNIQUE (openneuro_id, paper_doi));
        CREATE TABLE openneuro_paper_citations (
            id SERIAL PRIMARY KEY, openneuro_id VARCHAR(255) NOT NULL,
            primary_paper_doi TEXT NOT NULL, citing_paper_doi TEXT NOT NULL, run_id TEXT,
            UNIQUE (openneuro_id, primary_paper_doi, citing_paper_doi));
        CREATE TABLE openneuro_paper_citation_classifications (
            id SERIAL PRIMARY KEY, openneuro_id VARCHAR(255) NOT NULL,
            primary_paper_doi TEXT NOT NULL, citing_paper_doi TEXT NOT NULL, label TEXT,
            UNIQUE (openneuro_id, primary_paper_doi, citing_paper_doi));
        """
    )
    cur.execute("INSERT INTO papers VALUES (%s), (%s), ('10.1/citing1'), ('10.1/citing2');", (MNE_BIDS, REAL))
    cur.execute("INSERT INTO openneuro_dataset VALUES ('ds1', 2), ('ds2', 1);")
    # ds1: a real paper and MNE-BIDS; ds2: only MNE-BIDS.
    cur.execute(
        """
        INSERT INTO openneuro_paper_map (openneuro_id, openneuro_title, paper_doi, citations_status, citations_attempts)
        VALUES ('ds1', 'Dataset one', %s, 'ok', 0), ('ds1', 'Dataset one', %s, 'truncated', 2),
               ('ds2', 'Dataset two', %s, 'ok', 1);
        """,
        (REAL, MNE_BIDS, MNE_BIDS),
    )
    cur.execute(
        """
        INSERT INTO openneuro_paper_citations (openneuro_id, primary_paper_doi, citing_paper_doi)
        VALUES ('ds1', %s, '10.1/citing1'), ('ds1', %s, '10.1/citing1'), ('ds2', %s, '10.1/citing2');
        INSERT INTO openneuro_paper_citation_classifications (openneuro_id, primary_paper_doi, citing_paper_doi, label)
        VALUES ('ds1', %s, '10.1/citing1', 'REUSE');
        """,
        (REAL, MNE_BIDS, MNE_BIDS, MNE_BIDS),
    )
    conn.commit()
    try:
        yield conn
    finally:
        conn.close()
        admin.cursor().execute(f"DROP DATABASE IF EXISTS {name};")
        admin.close()


def _rows(cur, sql, *args):
    cur.execute(sql, args)
    return cur.fetchall()


def test_moves_every_column_and_resets_datasets(db):
    cur = db.cursor()
    assert C.find_tool_rows(cur) == {"openneuro": {"classifications": 1, "citations": 2, "mappings": 2}}
    moved = C.move_tool_papers(cur)
    db.commit()
    assert moved == {"mappings": 2, "citations": 2, "classifications": 1, "datasets_reset": 1}

    assert _rows(cur, "SELECT openneuro_id, openneuro_title, tool_label, citations_status, citations_attempts "
                      "FROM openneuro_tool_paper_map ORDER BY openneuro_id") == [
        ("ds1", "Dataset one", "MNE-BIDS", "truncated", 2),
        ("ds2", "Dataset two", "MNE-BIDS", "ok", 1),
    ]
    assert _rows(cur, "SELECT paper_doi FROM openneuro_paper_map") == [(REAL,)]
    assert _rows(cur, "SELECT count(*) FROM openneuro_tool_paper_citations") == [(2,)]
    assert _rows(cur, "SELECT label FROM openneuro_tool_paper_citation_classifications") == [("REUSE",)]
    # ds1 keeps its real paper; ds2 has none left and is reset for a re-map.
    assert _rows(cur, "SELECT dataset_id, papers FROM openneuro_dataset ORDER BY 1") == [("ds1", 1), ("ds2", None)]
    assert C.datasets_to_remap(cur) == {"openneuro": ["ds2"]}
    assert C.find_tool_rows(cur) == {}


def test_rows_without_a_mapping_are_found_and_moved(db):
    cur = db.cursor()
    C.move_tool_papers(cur)
    db.commit()
    # A run that loaded the tool pair before the move writes a link back afterwards.
    cur.execute("INSERT INTO openneuro_paper_citations (openneuro_id, primary_paper_doi, citing_paper_doi) "
                "VALUES ('ds2', %s, '10.1/citing1');", (MNE_BIDS,))
    db.commit()
    assert C.find_tool_rows(cur) == {"openneuro": {"classifications": 0, "citations": 1, "mappings": 0}}
    assert C.move_tool_papers(cur)["citations"] == 1
    db.commit()
    assert C.find_tool_rows(cur) == {}
    assert _rows(cur, "SELECT count(*) FROM openneuro_tool_paper_citations") == [(3,)]


def test_conflict_stops_with_nothing_moved(db):
    cur = db.cursor()
    C.move_tool_papers(cur)
    db.commit()
    # The same link is written back to the primary table with a different run_id.
    cur.execute("INSERT INTO openneuro_paper_citations (openneuro_id, primary_paper_doi, citing_paper_doi, run_id) "
                "VALUES ('ds2', %s, '10.1/citing2', 'later');", (MNE_BIDS,))
    db.commit()
    with pytest.raises(C.ToolPaperConflict, match="openneuro_tool_paper_citations"):
        C.move_tool_papers(cur)
    db.rollback()
    assert _rows(cur, "SELECT run_id FROM openneuro_paper_citations WHERE primary_paper_doi = %s", MNE_BIDS) == [("later",)]
    assert _rows(cur, "SELECT count(*) FROM openneuro_tool_paper_citations") == [(2,)]
