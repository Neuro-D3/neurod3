"""
utils.import_classifications against a real Postgres: a throwaway database made
for the test (never dag_data). Skipped when no Postgres is reachable (run it
inside the local Airflow containers).
"""

import json
import uuid

import pytest

psycopg2 = pytest.importorskip("psycopg2")

from utils import import_classifications as I  # noqa: E402
from utils.classify_fulltext_reuse import DEFAULT_MODEL, PROMPT_VERSION  # noqa: E402
from utils.environment import get_database_config  # noqa: E402

PRIMARY_A = "10.1038/Primary.A"      # stored with capitals, like some real primary DOIs
PRIMARY_B = "10.1/primary.b"
TOOL = "10.21105/joss.01896"


def _connect(dbname=None):
    cfg = get_database_config()
    return psycopg2.connect(host=cfg["host"], port=cfg["port"], user=cfg["user"], password=cfg["password"],
                            dbname=dbname or cfg["database"], connect_timeout=3)


CLS_COLUMNS = """
    id SERIAL PRIMARY KEY, dandi_id VARCHAR(255) NOT NULL,
    primary_paper_doi TEXT NOT NULL, citing_paper_doi TEXT NOT NULL,
    classification TEXT, confidence INT, same_lab BOOLEAN, same_lab_confidence INT, source_archive TEXT,
    reasoning TEXT, classification_model TEXT, classified_at TIMESTAMPTZ, status TEXT DEFAULT 'placeholder',
    run_id TEXT, prompt_version INT, mode TEXT, reuse_type TEXT, reuse_type_other TEXT, reused_modalities JSONB,
    reused_dandi_hosted BOOLEAN, reused_neurophysiology BOOLEAN, evidence_quotes JSONB, source_quotes JSONB,
    quote_warnings JSONB, hallucinated_quote_count INT, error_kind TEXT, usage JSONB, input_chars INT,
    truncation JSONB, provider TEXT,
    UNIQUE (dandi_id, primary_paper_doi, citing_paper_doi)
"""


@pytest.fixture
def db():
    try:
        admin = _connect()
    except Exception as e:  # no Postgres here
        pytest.skip(f"no Postgres: {e}")
    admin.autocommit = True
    name = f"import_cls_test_{uuid.uuid4().hex[:8]}"
    admin.cursor().execute(f"CREATE DATABASE {name};")
    conn = _connect(name)
    cur = conn.cursor()
    for prefix in ("dandi", "dandi_tool"):
        cur.execute(f"""
            CREATE TABLE {prefix}_paper_citations (
                id SERIAL PRIMARY KEY, dandi_id VARCHAR(255) NOT NULL,
                primary_paper_doi TEXT NOT NULL, citing_paper_doi TEXT NOT NULL,
                UNIQUE (dandi_id, primary_paper_doi, citing_paper_doi));
            CREATE TABLE {prefix}_paper_citation_classifications ({CLS_COLUMNS});
        """)
    cur.executemany(
        "INSERT INTO dandi_paper_citations (dandi_id, primary_paper_doi, citing_paper_doi) VALUES (%s, %s, %s);",
        [
            ("000001", PRIMARY_A, "10.9/new"),       # no row: filled
            ("000001", PRIMARY_B, "10.9/new"),       # same citing paper, 2nd primary: filled too
            ("000001", PRIMARY_A, "10.9/ours"),      # current judgement: kept
            ("000001", PRIMARY_A, "10.9/failed"),    # no_full_text: filled
            ("000001", PRIMARY_A, "10.9/stale"),     # older prompt: filled
        ],
    )
    cur.execute("INSERT INTO dandi_tool_paper_citations (dandi_id, primary_paper_doi, citing_paper_doi) "
                "VALUES ('000001', %s, '10.9/tooluser');", (TOOL,))
    cur.executemany(
        "INSERT INTO dandi_paper_citation_classifications (dandi_id, primary_paper_doi, citing_paper_doi, "
        "classification, status, prompt_version, classification_model) VALUES ('000001', %s, %s, %s, %s, %s, %s);",
        [
            (PRIMARY_A, "10.9/ours", "MENTION", "classified", PROMPT_VERSION, DEFAULT_MODEL),
            (PRIMARY_A, "10.9/failed", None, "no_full_text", PROMPT_VERSION, DEFAULT_MODEL),
            (PRIMARY_A, "10.9/stale", "NEITHER", "classified", PROMPT_VERSION - 1, DEFAULT_MODEL),
        ],
    )
    conn.commit()
    yield conn
    conn.close()
    admin.cursor().execute(f"DROP DATABASE {name};")
    admin.close()


def _entry(doi, ds="000001", mode="citing", classification="REUSE", **extra):
    e = {
        "classification": classification, "confidence": 9, "reasoning": "Ben's reasoning.",
        "evidence_quotes": [{"quote": "q", "verbatim": True}], "source_quotes": [], "quote_warnings": [],
        "hallucinated_quote_count": 0, "same_lab": False, "same_lab_confidence": 7, "source_archive": None,
        "reused_modalities": ["ephys"], "reuse_type": "NEW_ANALYSIS" if classification == "REUSE" else None,
        "reuse_type_other": None, "reused_neurophysiology": True, "reused_dandi_hosted": True,
        "mode": mode, "prompt_version": PROMPT_VERSION, "paper_doi": doi, "citing_doi": doi, "dandiset_id": ds,
        "input_chars": 1000, "truncation": None, "usage": {"cost": 0.003}, "model": DEFAULT_MODEL,
        "provider": "OpenAI", "error": None, "error_kind": None, "title": "T",
    }
    e.update(extra)
    return e


@pytest.fixture
def ben(tmp_path):
    root = tmp_path / "classification_caches"
    citing, direct = root / ".fulltext_classification_cache", root / ".fulltext_direct_cache"
    citing.mkdir(parents=True)
    direct.mkdir()
    entries = {
        citing / "new.json": _entry("10.9/NEW",                # DOI case differs from ours
                                    evidence_quotes=[{"quote": "Harvey et\u0002\u0000 al."}],
                                    reasoning="NUL\u0000 in text"),
        citing / "ours.json": _entry("10.9/ours"),
        citing / "failed.json": _entry("10.9/failed", classification="MENTION"),
        citing / "stale.json": _entry("10.9/stale"),
        citing / "tool.json": _entry("10.9/tooluser", classification="MENTION"),
        citing / "noedge.json": _entry("10.9/unknown"),
        citing / "olderprompt.json": _entry("10.9/new", prompt_version=PROMPT_VERSION - 1),
        citing / "othermodel.json": _entry("10.9/new", model="deepseek/x"),
        citing / "errored.json": _entry("10.9/new", error="timeout", classification="ERROR"),
        direct / "primary.json": _entry("10.1038/primary.a", mode="direct", classification="PRIMARY"),
        # A tool paper is not the dataset's own paper: no direct pair, even with a tool edge.
        direct / "toolself.json": _entry(TOOL, mode="direct", classification="PRIMARY"),
        # A citing paper judged in direct mode: not put onto its citing edge.
        direct / "namer.json": _entry("10.9/new", mode="direct", classification="REUSE"),
    }
    for path, e in entries.items():
        path.write_text(json.dumps(e), encoding="utf-8")
    (citing / "._new.json").write_bytes(b"\x00\x05\x16\x07Mac OS X")
    (citing / "broken.json").write_text("{nope", encoding="utf-8")
    return root


def _rows(conn, table="dandi_paper_citation_classifications"):
    cur = conn.cursor()
    cur.execute(f"SELECT primary_paper_doi, citing_paper_doi, classification, status, run_id, "
                f"classification_model, prompt_version, mode, provider, usage FROM {table} ORDER BY 1, 2;")
    return {(r[0], r[1]): r[2:] for r in cur.fetchall()}


EXPECTED = {
    "imported": 5, "kept_ours": 1, "no_edge": 2, "other_prompt_or_model": 2,
    "direct_not_primary": 1, "macos_junk": 1, "unreadable": 1, "error_entry": 1,
    "rows": 6,  # new x2 primaries, failed, stale, tool, direct
}


def test_lists_without_writing(db, ben):
    before = _rows(db)
    assert I.import_classifications(ben, db, report=lambda _: None) == EXPECTED
    assert _rows(db) == before


def test_imports_onto_our_edges_and_keeps_current_judgements(db, ben):
    assert I.import_classifications(ben, db, apply=True, report=lambda _: None) == EXPECTED
    rows = _rows(db)
    imported = ("classified", "import:ben-classification-cache", DEFAULT_MODEL, PROMPT_VERSION)
    assert rows[(PRIMARY_A, "10.9/new")][:5] == ("REUSE",) + imported
    assert rows[(PRIMARY_B, "10.9/new")][0] == "REUSE"
    assert rows[(PRIMARY_A, "10.9/new")][5:7] == ("citing", "OpenAI")
    assert rows[(PRIMARY_A, "10.9/new")][7] == {"cost": 0.003}
    cur = db.cursor()
    cur.execute("SELECT reasoning, evidence_quotes FROM dandi_paper_citation_classifications "
                "WHERE citing_paper_doi = '10.9/new' AND primary_paper_doi = %s;", (PRIMARY_A,))
    assert cur.fetchone() == ("NUL in text", [{"quote": "Harvey et\u0002 al."}])  # NUL dropped
    assert rows[(PRIMARY_A, "10.9/ours")][:2] == ("MENTION", "classified")
    assert rows[(PRIMARY_A, "10.9/ours")][2] is None                      # untouched
    assert rows[(PRIMARY_A, "10.9/failed")][:2] == ("MENTION", "classified")
    assert rows[(PRIMARY_A, "10.9/stale")][0] == "REUSE"
    assert rows[(PRIMARY_A, PRIMARY_A)][:2] == ("PRIMARY", "classified")  # direct, our DOI casing
    assert (PRIMARY_A, "10.9/unknown") not in rows
    assert rows[(PRIMARY_A, "10.9/new")][5] == "citing"                   # not the direct entry
    tool = _rows(db, "dandi_tool_paper_citation_classifications")
    assert tool[(TOOL, "10.9/tooluser")][0] == "MENTION"
    assert (TOOL, TOOL) not in tool


def test_rerun_finds_nothing_to_do(db, ben):
    I.import_classifications(ben, db, apply=True, report=lambda _: None)
    again = I.import_classifications(ben, db, apply=True, report=lambda _: None)
    assert (again["imported"], again["rows"], again["kept_ours"]) == (0, 0, 6)


def test_a_judgement_written_meanwhile_is_kept(db, ben):
    """The database re-checks: a current row the DAG wrote after the import
    read ours is not replaced."""
    real_load = I._load_current

    def load_then_dag_writes(cursor):
        current = real_load(cursor)
        cursor.execute("INSERT INTO dandi_paper_citation_classifications (dandi_id, primary_paper_doi, "
                       "citing_paper_doi, classification, status, prompt_version, classification_model) "
                       "VALUES ('000001', %s, '10.9/new', 'NEITHER', 'classified', %s, %s);",
                       (PRIMARY_A, PROMPT_VERSION, DEFAULT_MODEL))
        return current

    I._load_current = load_then_dag_writes
    try:
        counts = I.import_classifications(ben, db, apply=True, report=lambda _: None)
    finally:
        I._load_current = real_load
    assert counts["rows"] == 5
    assert _rows(db)[(PRIMARY_A, "10.9/new")][0] == "NEITHER"
    assert _rows(db)[(PRIMARY_B, "10.9/new")][0] == "REUSE"


def test_progress_is_a_percentage_of_the_files(db, ben):
    lines = []
    I.import_classifications(ben, db, label="Ben's classifications", report=lines.append, step_percent=50)
    assert [line.split(" (")[0] for line in lines] == [
        "Iterated through 50% of Ben's classifications",
        "Iterated through 100% of Ben's classifications",
    ]
    assert lines[-1].endswith("5 to import (6 rows), 1 kept ours, 2 with no edge yet")
