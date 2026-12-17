"""
main._primary_paper_origin against a throwaway Postgres database: mapped
datasets and papers split by origin (the archive's records, find_reuse's
imported review, added by admin, found by our AI search), papers per dataset,
and where the AI search stands for no-paper datasets. Skipped when no Postgres
is reachable.
"""

import os
import uuid

import psycopg
import pytest
from psycopg.rows import dict_row

import main as M

SCHEMA = """
CREATE TABLE dandi_paper_map (dandi_id TEXT, paper_doi TEXT, doi_source TEXT);
CREATE TABLE dandi_dataset (id SERIAL, dataset_id TEXT, dataset_status TEXT);
CREATE TABLE primary_paper_reviews (source TEXT, dataset_id TEXT, status TEXT);
CREATE TABLE primary_paper_candidates (source TEXT, dataset_id TEXT, doi TEXT, found_by TEXT[], review_call TEXT);

-- 000001: records only, two papers (one DOI in two cases counts once)
-- 000002: imported review and AI search: imported comes first
-- 000003: records and imported review: the records'
-- 000004: AI search only (found by the search, and also typed in by a reviewer)
-- 000005: a DOI a reviewer typed in: added by admin
-- 000006: confirmed in the tab but known only from find_reuse's review: added by admin
-- 000007: AI search and added by admin: added by admin comes first
-- 000008: review-tab row with no candidate row: nothing shows the AI found it
-- 000009: AI search; the candidate's DOI differs in case, and its call was cleared since
INSERT INTO dandi_paper_map VALUES
  ('000001', '10.1/r1', 'relatedResource'), ('000001', '10.1/R1', 'description'), ('000001', '10.1/r2', 'description'),
  ('000002', '10.1/a1', 'find_reuse_review'), ('000002', '10.1/a2', 'primary_paper_review'),
  ('000003', '10.1/r3', 'relatedResource'), ('000003', '10.1/a3', 'find_reuse_review'),
  ('000004', '10.1/s4', 'primary_paper_review'),
  ('000005', '10.1/h5', 'primary_paper_review'),
  ('000006', '10.1/f6', 'primary_paper_review'),
  ('000007', '10.1/s7', 'primary_paper_review'), ('000007', '10.1/h7', 'primary_paper_review'),
  ('000008', '10.1/x8', 'primary_paper_review'),
  ('000009', '10.1/S9', 'primary_paper_review'),
  -- one paper on two datasets with two origins: the paper counts once, as added by admin
  ('000005', '10.1/s4', 'primary_paper_review');

INSERT INTO primary_paper_candidates VALUES
  ('DANDI', '000002', '10.1/a1', '{find_reuse_review}', 'primary'),
  ('DANDI', '000002', '10.1/a2', '{names_dataset_id}', 'primary'),
  ('DANDI', '000004', '10.1/s4', '{llm_memory,reviewer_added}', 'primary'),
  ('DANDI', '000005', '10.1/h5', '{reviewer_added}', 'primary'),
  ('DANDI', '000005', '10.1/s4', '{reviewer_added}', 'primary'),
  ('DANDI', '000006', '10.1/f6', '{find_reuse_review}', 'primary'),
  ('DANDI', '000007', '10.1/s7', '{author_title_search}', 'primary'),
  ('DANDI', '000007', '10.1/h7', '{reviewer_added}', 'primary'),
  ('DANDI', '000009', '10.1/s9', '{author_title_search}', NULL),
  -- another archive's candidate with the same id and DOI must not leak in (000008 would turn AI)
  ('OpenNeuro', '000008', '10.1/x8', '{llm_memory}', 'primary');

INSERT INTO dandi_dataset (dataset_id, dataset_status) VALUES
  ('000001', 'mapped'), ('000002', 'mapped'), ('000003', 'mapped'), ('000004', 'mapped'), ('000005', 'mapped'),
  ('000006', 'mapped'), ('000007', 'mapped'), ('000008', 'mapped'), ('000009', 'mapped'),
  ('000010', 'no_paper'), ('000011', 'no_paper'), ('000012', 'no_paper'), ('000013', 'no_paper'),
  ('000014', 'no_paper'), ('000015', 'no_paper'), ('000016', 'no_paper'), ('000017', 'excluded');
INSERT INTO primary_paper_reviews VALUES
  ('DANDI', '000002', 'confirmed'),
  ('DANDI', '000010', 'proposed'), ('DANDI', '000011', 'unsure'), ('DANDI', '000012', 'none_chosen'),
  ('DANDI', '000013', 'rejected'), ('DANDI', '000014', 'no_candidates'), ('DANDI', '000015', 'error'),
  ('DANDI', '000017', 'proposed');
"""


def _conninfo(dbname):
    return (f"host={os.getenv('DB_HOST', 'postgres')} port={os.getenv('DB_PORT', '5432')} dbname={dbname} "
            f"user={os.getenv('DB_USER', 'airflow')} password={os.getenv('DB_PASSWORD', 'airflow')}")


@pytest.fixture
def cursor():
    name = f"test_origin_{uuid.uuid4().hex[:8]}"
    try:
        admin = psycopg.connect(_conninfo(os.getenv("DB_NAME", "dag_data")), autocommit=True)
    except psycopg.Error:
        pytest.skip("no Postgres reachable")
    admin.execute(f'CREATE DATABASE "{name}"')
    conn = psycopg.connect(_conninfo(name))
    conn.execute(SCHEMA)
    try:
        with conn.cursor(row_factory=dict_row) as cur:
            yield cur
    finally:
        conn.close()
        admin.execute(f'DROP DATABASE "{name}" WITH (FORCE)')
        admin.close()


def _split(out, unit):
    return {k: out[f"{unit}_{k}"] for k in ("from_records", "imported_review", "added_by_admin", "recovered_by_ai")}


def test_origin_split_and_review_funnel(cursor):
    out = M._primary_paper_origin(cursor, "DANDI", "dandi_paper_map", "dandi_id")
    # records: 000001, 000003. imported: 000002. admin: 000005, 000006, 000007, 000008. AI: 000004, 000009.
    assert _split(out, "datasets") == {"from_records": 2, "imported_review": 1, "added_by_admin": 4,
                                       "recovered_by_ai": 2}
    # The four lines add up to the mapped datasets.
    cursor.execute("SELECT COUNT(DISTINCT dandi_id)::int AS n FROM dandi_paper_map")
    assert sum(_split(out, "datasets").values()) == cursor.fetchone()["n"] == 9
    # records: r1 (both cases), r2, r3. imported: a1, a3 (a3's dataset is the records', the paper is not).
    # admin: h5, f6, h7, x8, and s4 (typed in on 000005, found by the search on 000004).
    # AI: a2, s7, s9.
    assert _split(out, "papers") == {"from_records": 3, "imported_review": 2, "added_by_admin": 5,
                                     "recovered_by_ai": 3}
    cursor.execute("SELECT COUNT(DISTINCT lower(paper_doi))::int AS n FROM dandi_paper_map")
    assert sum(_split(out, "papers").values()) == cursor.fetchone()["n"] == 13
    assert out["papers_per_dataset"] == [{"papers": "1", "datasets": 4, "recovered_by_ai": 2},
                                         {"papers": "2", "datasets": 5, "recovered_by_ai": 0}]
    # No-paper datasets only: the excluded 000017 is left out; 000016 has no review.
    assert out["ai_review"] == {"waiting": 3, "searched_no_paper": 2, "confirmed_not_mapped": 0, "not_searched": 2}


def test_a_typed_in_doi_is_not_counted_as_ai(cursor):
    """B7: a paper a reviewer added by hand used to show as "1 dataset by AI"."""
    cursor.execute("DELETE FROM dandi_paper_map WHERE dandi_id <> '000005' OR paper_doi <> '10.1/h5'")
    out = M._primary_paper_origin(cursor, "DANDI", "dandi_paper_map", "dandi_id")
    assert _split(out, "datasets") == {"from_records": 0, "imported_review": 0, "added_by_admin": 1,
                                       "recovered_by_ai": 0}
    assert _split(out, "papers") == {"from_records": 0, "imported_review": 0, "added_by_admin": 1,
                                     "recovered_by_ai": 0}
    assert out["papers_per_dataset"] == [{"papers": "1", "datasets": 1, "recovered_by_ai": 0}]


def test_find_reuse_papers_carry_no_ai_claim(cursor):
    """B7: every paper from find_reuse's review file used to count as recovered by AI."""
    cursor.execute("DELETE FROM dandi_paper_map WHERE doi_source <> 'find_reuse_review'")
    out = M._primary_paper_origin(cursor, "DANDI", "dandi_paper_map", "dandi_id")
    assert _split(out, "datasets") == {"from_records": 0, "imported_review": 2, "added_by_admin": 0,
                                       "recovered_by_ai": 0}
    assert out["papers_recovered_by_ai"] == 0 and out["papers_imported_review"] == 2


def test_review_confirmations_from_the_real_candidates_table(cursor):
    """_attach_review_confirmations against Postgres: the right archive, DOIs matched in any case, every call read."""
    cursor.execute("ALTER TABLE primary_paper_candidates ADD COLUMN reviewed_by TEXT, ADD COLUMN reviewed_at TIMESTAMPTZ")
    cursor.execute("UPDATE primary_paper_candidates SET reviewed_by = 'nate', reviewed_at = '2026-12-16T10:00:00+00' "
                   "WHERE review_call IS NOT NULL")
    papers = [{"paper_doi": "10.1/S9", "doi_source": "primary_paper_review"}]
    M._attach_review_confirmations(cursor, "DANDI", "000009", papers)
    assert papers[0]["review_confirmation"] == {"review_call": None, "reviewed_by": None, "reviewed_at": None,
                                                "found_by": ["author_title_search"]}
    papers = [{"paper_doi": "10.1/h5", "doi_source": "primary_paper_review"},
              {"paper_doi": "10.1/unknown", "doi_source": "primary_paper_review"}]
    M._attach_review_confirmations(cursor, "DANDI", "000005", papers)
    assert papers[0]["review_confirmation"]["found_by"] == ["reviewer_added"]
    assert papers[0]["review_confirmation"]["reviewed_by"] == "nate"
    assert papers[0]["review_confirmation"]["reviewed_at"].startswith("2026-12-16T10:00:00")
    assert "review_confirmation" not in papers[1]
    # 000008 has a candidate only under another archive: nothing is attached for DANDI.
    papers = [{"paper_doi": "10.1/x8", "doi_source": "primary_paper_review"}]
    M._attach_review_confirmations(cursor, "DANDI", "000008", papers)
    assert "review_confirmation" not in papers[0]


def test_no_review_table_leaves_ai_review_empty(cursor):
    cursor.execute("DROP TABLE primary_paper_reviews")
    out = M._primary_paper_origin(cursor, "DANDI", "dandi_paper_map", "dandi_id")
    assert out["ai_review"] is None
    assert out["datasets_recovered_by_ai"] == 2


def test_without_the_candidates_table_nothing_is_called_ai(cursor):
    cursor.execute("DROP TABLE primary_paper_candidates")
    out = M._primary_paper_origin(cursor, "DANDI", "dandi_paper_map", "dandi_id")
    assert _split(out, "datasets") == {"from_records": 2, "imported_review": 1, "added_by_admin": 6,
                                       "recovered_by_ai": 0}
    assert out["papers_recovered_by_ai"] == 0


def test_a_map_without_doi_source_has_no_split(cursor):
    cursor.execute("ALTER TABLE dandi_paper_map DROP COLUMN doi_source")
    out = M._primary_paper_origin(cursor, "DANDI", "dandi_paper_map", "dandi_id")
    assert _split(out, "datasets") == {"from_records": None, "imported_review": None, "added_by_admin": None,
                                       "recovered_by_ai": None}
    assert out["papers_per_dataset"] == [] and out["ai_review"] is None


def test_an_empty_map_counts_zero(cursor):
    cursor.execute("DELETE FROM dandi_paper_map")
    out = M._primary_paper_origin(cursor, "DANDI", "dandi_paper_map", "dandi_id")
    assert _split(out, "datasets") == {"from_records": 0, "imported_review": 0, "added_by_admin": 0,
                                       "recovered_by_ai": 0}
    assert _split(out, "papers") == {"from_records": 0, "imported_review": 0, "added_by_admin": 0,
                                     "recovered_by_ai": 0}
