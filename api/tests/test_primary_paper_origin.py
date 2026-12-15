"""
main._primary_paper_origin against a throwaway Postgres database: mapped
datasets and papers split by origin (the archive's records, or AI-found and
admin-confirmed only), papers per dataset, and where the AI search stands for
no-paper datasets. Skipped when no Postgres is reachable.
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

-- 000001: records only, two papers (one DOI in two cases counts once)
-- 000002: AI only, two papers
-- 000003: records and AI: the records'
INSERT INTO dandi_paper_map VALUES
  ('000001', '10.1/r1', 'relatedResource'), ('000001', '10.1/R1', 'description'), ('000001', '10.1/r2', 'description'),
  ('000002', '10.1/a1', 'find_reuse_review'), ('000002', '10.1/a2', 'primary_paper_review'),
  ('000003', '10.1/r3', 'relatedResource'), ('000003', '10.1/a3', 'find_reuse_review');

INSERT INTO dandi_dataset (dataset_id, dataset_status) VALUES
  ('000001', 'mapped'), ('000002', 'mapped'), ('000003', 'mapped'),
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


def test_origin_split_and_review_funnel(cursor):
    out = M._primary_paper_origin(cursor, "DANDI", "dandi_paper_map", "dandi_id")
    assert (out["datasets_from_records"], out["datasets_recovered_by_ai"]) == (2, 1)
    # r1 (both cases), r2, r3 from records; a1, a2, a3 AI-only (a3's dataset is the records', the paper is not)
    assert (out["papers_from_records"], out["papers_recovered_by_ai"]) == (3, 3)
    assert out["papers_per_dataset"] == [{"papers": "2", "datasets": 3, "recovered_by_ai": 1}]
    # No-paper datasets only: the excluded 000017 is left out; 000016 has no review.
    assert out["ai_review"] == {"waiting": 3, "searched_no_paper": 2, "confirmed_not_mapped": 0, "not_searched": 2}


def test_no_review_table_leaves_ai_review_empty(cursor):
    cursor.execute("DROP TABLE primary_paper_reviews")
    out = M._primary_paper_origin(cursor, "DANDI", "dandi_paper_map", "dandi_id")
    assert out["ai_review"] is None
    assert out["datasets_recovered_by_ai"] == 1
