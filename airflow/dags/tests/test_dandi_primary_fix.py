"""
utils.dandi_primary_fix and utils.pipeline_snapshot against a real Postgres: a
throwaway database made for the test (never dag_data). Skipped when no
Postgres is reachable (run it inside the local Airflow containers).
"""

import uuid

import pytest

psycopg2 = pytest.importorskip("psycopg2")

from utils import dandi_primary_fix as F  # noqa: E402
from utils import pipeline_snapshot as S  # noqa: E402
from utils.environment import get_database_config  # noqa: E402

REVIEW = "10.1016/j.tins.2012.11.006"   # excluded on 000336
OTHER = "10.1038/s41597-023-02214-y"    # excluded on 000336 and 000871, fine elsewhere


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
    name = f"primary_fix_test_{uuid.uuid4().hex[:8]}"
    admin.cursor().execute(f"CREATE DATABASE {name};")
    conn = _connect(name)
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE dandi_dataset (dataset_id TEXT PRIMARY KEY, title TEXT, description TEXT, papers INT,
                                    asset_count INT);
        CREATE TABLE dandi_paper_map (id SERIAL PRIMARY KEY, dandi_id TEXT, paper_doi TEXT, doi_source TEXT,
                                      citations_status TEXT, citations_checked_at TIMESTAMPTZ);
        CREATE TABLE dandi_tool_paper_map (id SERIAL PRIMARY KEY, dandi_id TEXT, paper_doi TEXT);
        CREATE TABLE dandi_paper_citations (id SERIAL PRIMARY KEY, dandi_id TEXT, primary_paper_doi TEXT,
                                            citing_paper_doi TEXT);
        CREATE TABLE dandi_paper_citation_classifications (id SERIAL PRIMARY KEY, dandi_id TEXT,
            primary_paper_doi TEXT, citing_paper_doi TEXT, classification TEXT, status TEXT, run_id TEXT);
    """)
    cur.executemany("INSERT INTO dandi_dataset (dataset_id, title, description, papers, asset_count) "
                    "VALUES (%s, %s, 'A real dataset description.', %s, 10);", [
        ("000336", "OpenScope dendritic coupling", 2), ("000871", "OpenScope predictive learning", 2),
        ("000037", "OpenScope credit assignment", 1), ("000020", "Patch-seq recordings", 0),
        ("000023", "Patch-seq human", 0), ("000034", "SpikeInterface", 0),
    ])
    cur.executemany("INSERT INTO dandi_paper_map (dandi_id, paper_doi, doi_source) VALUES (%s, %s, 'relatedResource');", [
        ("000336", "10.1016/J.TINS.2012.11.006"), ("000336", OTHER),
        ("000871", OTHER), ("000871", "10.1/kept"),
        ("000037", OTHER),
    ])
    cur.executemany("INSERT INTO dandi_paper_citations (dandi_id, primary_paper_doi, citing_paper_doi) "
                    "VALUES (%s, %s, %s);", [
        ("000336", "10.1016/J.TINS.2012.11.006", "10.9/a"), ("000336", "10.1016/J.TINS.2012.11.006", "10.9/b"),
        ("000336", OTHER, "10.9/c"), ("000871", OTHER, "10.9/c"), ("000871", "10.1/kept", "10.9/d"),
        ("000037", OTHER, "10.9/c"),
    ])
    cur.executemany("INSERT INTO dandi_paper_citation_classifications (dandi_id, primary_paper_doi, citing_paper_doi, "
                    "classification, status, run_id) VALUES (%s, %s, %s, %s, %s, %s);", [
        ("000336", "10.1016/J.TINS.2012.11.006", "10.9/a", "MENTION", "classified", "import:ben"),
        ("000871", "10.1/kept", "10.9/d", "REUSE", "classified", "scheduled__1"),
        ("000037", OTHER, "10.9/c", "MENTION", "classified", "import:ben"),
        ("000037", OTHER, "10.9/e", None, "no_full_text", "scheduled__1"),
    ])
    conn.commit()
    yield conn
    conn.close()
    admin.cursor().execute(f"DROP DATABASE {name};")
    admin.close()


def _count(cur, table, where="TRUE"):
    cur.execute(f"SELECT count(*) FROM {table} WHERE {where};")
    return cur.fetchone()[0]


def test_lists_then_deletes_only_the_excluded_pairs(db):
    cur = db.cursor()
    found = {(ds, doi): counts for ds, doi, counts in F.find_excluded_rows(cur)}
    assert found == {
        ("000336", REVIEW): {"classifications": 1, "citations": 2, "mappings": 1},   # stored in capitals
        ("000336", OTHER): {"classifications": 0, "citations": 1, "mappings": 1},
        ("000871", OTHER): {"classifications": 0, "citations": 1, "mappings": 1},
    }
    assert F.delete_excluded_rows(cur) == {"mappings": 3, "citations": 4, "classifications": 1, "datasets_reset": 1}
    db.commit()
    assert F.find_excluded_rows(cur) == []
    # The same paper on the dataset it belongs to, and 000871's other paper, are untouched.
    assert _count(cur, "dandi_paper_map", "dandi_id = '000037'") == 1
    assert _count(cur, "dandi_paper_citations", "dandi_id = '000037'") == 1
    assert _count(cur, "dandi_paper_citation_classifications", "dandi_id = '000037'") == 2
    assert _count(cur, "dandi_paper_map", "dandi_id = '000871'") == 1
    assert _count(cur, "dandi_paper_citation_classifications", "dandi_id = '000871'") == 1
    cur.execute("SELECT dataset_id, papers, dataset_status FROM dandi_dataset WHERE dataset_id IN ('000336', '000871') "
                "ORDER BY 1;")
    assert cur.fetchall() == [("000336", None, "pending"), ("000871", 1, "mapped")]
    # A second run changes nothing.
    assert F.delete_excluded_rows(cur) == {"mappings": 0, "citations": 0, "classifications": 0, "datasets_reset": 0}


def test_remap_lists_held_dandisets_missing_an_expected_paper(db):
    cur = db.cursor()
    # 000020: reviewer-confirmed paper; 000023: bioRxiv link. 000336 still has its (excluded) papers.
    assert F.datasets_to_remap(cur) == ["000020", "000023"]
    F.delete_excluded_rows(cur)
    assert F.datasets_to_remap(cur) == ["000020", "000023", "000336"]     # reset by the cleanup
    cur.execute("INSERT INTO dandi_tool_paper_map (dandi_id, paper_doi) VALUES ('000023', '10.1101/2020.03.31.018820');")
    cur.execute("UPDATE dandi_dataset SET papers = 0 WHERE dataset_id = '000336';")
    assert F.datasets_to_remap(cur) == ["000020"]

    # The paper is stored, but its citing papers are not there yet: still waiting.
    cur.execute("INSERT INTO dandi_paper_map (dandi_id, paper_doi) VALUES ('000020', '10.1016/J.Cell.2020.09.057');")
    assert F.datasets_to_remap(cur) == ["000020"]                         # fetch never attempted
    cur.execute("UPDATE dandi_paper_map SET citations_status = 'failed', citations_checked_at = NOW() "
                "WHERE dandi_id = '000020';")
    assert F.datasets_to_remap(cur) == ["000020"]                         # fetch failed
    for status in ("complete", "truncated", None):                        # None: nothing to ask OpenAlex about
        cur.execute("UPDATE dandi_paper_map SET citations_status = %s WHERE dandi_id = '000020';", (status,))
        assert F.datasets_to_remap(cur) == []
    # A row from before the status columns: no status, no check time, but its links are stored.
    cur.execute("UPDATE dandi_paper_map SET citations_checked_at = NULL WHERE dandi_id = '000020';")
    assert F.datasets_to_remap(cur) == ["000020"]
    cur.execute("INSERT INTO dandi_paper_citations (dandi_id, primary_paper_doi, citing_paper_doi) "
                "VALUES ('000020', '10.1016/J.Cell.2020.09.057', '10.9/z');")
    assert F.datasets_to_remap(cur) == []


def test_remap_without_citation_columns_goes_by_stored_papers(db):
    cur = db.cursor()
    cur.execute("ALTER TABLE dandi_paper_map DROP COLUMN citations_status, DROP COLUMN citations_checked_at;")
    cur.execute("INSERT INTO dandi_paper_map (dandi_id, paper_doi) VALUES ('000020', '10.1016/j.cell.2020.09.057');")
    assert F.datasets_to_remap(cur) == ["000023"]


def test_expected_papers_leave_out_excluded_ones():
    expected = F.expected_papers()
    assert "000336" not in expected and "000871" not in expected
    assert expected["000020"] == ["10.1016/j.cell.2020.09.057"]
    assert all(doi == doi.lower() for dois in expected.values() for doi in dois)


def test_snapshot_counts_and_is_stored_once(db):
    cur = db.cursor()
    m = S.current_metrics(cur)["dandi"]
    assert (m["primary_paper_links"], m["datasets_with_primary_paper"], m["primary_papers_distinct"]) == (5, 3, 3)
    assert m["primary_by_source"] == {"relatedResource": 5}
    assert (m["citation_links"], m["datasets_with_citation_links"]) == (6, 3)
    assert m["classified_pairs"] == 3 and m["classified_by_label"] == {"MENTION": 2, "REUSE": 1}
    assert m["classified_from_import"] == 2 and m["unclassified_attempts"] == {"no_full_text": 1}
    assert S.current_metrics(cur)["sparc"]["citation_links"] == 0           # no tables: counts as empty

    assert S.record(cur, "before")["dandi"]["citation_links"] == 6
    assert S.record(cur, "before", once=True) is None
    F.delete_excluded_rows(cur)
    assert S.record(cur, "after", once=True)["dandi"]["citation_links"] == 2
    rows = [(r["label"], r["metrics"]["citation_links"]) for r in S.stored(cur) if r["archive"] == "dandi"]
    assert rows == [("before", 6), ("after", 2)]
