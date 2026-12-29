"""
Benchmarks tab endpoints (api/benchmarks.py) against a throwaway Postgres
database. Skipped when no Postgres is reachable. The tables are created with
the columns the DAG side writes (airflow/dags/evals/store.py and the reuse
benchmark's own DDL), since the API image does not ship the dags package.
"""

import contextlib
import os
import uuid

import psycopg
import pytest
from fastapi.testclient import TestClient

import auth as A
import benchmarks as B
import main as M

SECRET = "test-secret"

EVAL_SCHEMA = """
CREATE TABLE eval_runs (
    id BIGSERIAL PRIMARY KEY, benchmark TEXT NOT NULL, run_group TEXT NOT NULL, model TEXT, reasoning_effort TEXT,
    prompt_version INTEGER, status TEXT NOT NULL DEFAULT 'running', started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ, started_by TEXT, items INTEGER, cost_usd NUMERIC(12, 6), seconds INTEGER,
    params JSONB, metrics JSONB, error TEXT);
CREATE TABLE eval_results (
    id BIGSERIAL PRIMARY KEY, run_id BIGINT NOT NULL REFERENCES eval_runs (id) ON DELETE CASCADE,
    item_id TEXT NOT NULL, answer TEXT, outcome TEXT, detail JSONB, cost_usd NUMERIC(12, 6), error TEXT,
    UNIQUE (run_id, item_id));

INSERT INTO eval_runs (id, benchmark, run_group, model, reasoning_effort, prompt_version, status, started_at,
                       finished_at, started_by, items, cost_usd, seconds, metrics) VALUES
  (1, 'primary_paper', 'g-old', 'vendor/old', 'medium', 1, 'finished', '2026-12-20T10:00:00Z',
   '2026-12-20T10:08:00Z', 'command line', 2, 0.01, 480, '{"precision": 0.5, "recall": 0.5, "needs_review": 0}'),
  (2, 'primary_paper', 'g-new', 'vendor/new', 'medium', 1, 'finished', '2026-12-23T10:00:00Z',
   '2026-12-23T10:08:00Z', 'Airflow primary_paper_benchmark', 3, 0.405391, 483,
   '{"precision": 0.9474, "precision_min": 0.6316, "precision_max": 0.9649, "recall": 0.8372, "f1": 0.8889,
     "tp": 72, "fp": 4, "fn": 9, "tn": 41, "needs_review": 38,
     "matrix": {"confirmed": {"right": 72}, "none_confirmed": {"correct_none": 41}}}'),
  (3, 'another_benchmark', 'g-x', 'vendor/x', NULL, NULL, 'finished', '2026-12-24T10:00:00Z', NULL, NULL, 1, 0, 1, '{}');
INSERT INTO eval_results (run_id, item_id, answer, outcome, detail, cost_usd, error) VALUES
  (2, 'DANDI:000028', '10.9/new', 'needs_review',
   '{"dataset_id": "000028", "title": "Rejected pick", "row": "none_confirmed", "confidence": 9,
     "pick": {"doi": "10.9/new", "title": "A new paper", "found_by": ["llm_memory"]},
     "reviewer_calls": {"10.1152/jn.00105.2020": "not_primary"}, "outcome": "stale value in detail"}', 0.0025, NULL),
  (2, 'DANDI:000020', '10.1016/j.cell.2020.09.057', 'right',
   '{"dataset_id": "000020", "title": "Patch-seq", "row": "confirmed", "confidence": 10}', 0.0027, NULL),
  (2, 'DANDI:000050', NULL, 'error', '{"dataset_id": "000050", "status": "error"}', 0, 'LookupFailed: no answer'),
  (1, 'DANDI:000020', NULL, 'missed', '{"dataset_id": "000020"}', 0.001, NULL);
"""

REUSE_SCHEMA = """
CREATE TABLE reuse_benchmark_runs (
    id SERIAL PRIMARY KEY, run_id TEXT UNIQUE NOT NULL, started_at TIMESTAMPTZ, finished_at TIMESTAMPTZ,
    pair_set TEXT, model TEXT, reasoning_effort TEXT, prompt_version INTEGER, answer_key_sha256 TEXT,
    upstream_commit TEXT, dry_run BOOLEAN, passed BOOLEAN, failures JSONB, thresholds JSONB, metrics JSONB,
    mapping_coverage JSONB, usage JSONB);
INSERT INTO reuse_benchmark_runs (run_id, started_at, finished_at, pair_set, model, dry_run, passed, failures,
                                  thresholds, metrics, usage) VALUES
  ('manual__a', '2026-11-01T00:00:00Z', '2026-11-01T00:10:00Z', 'smoke', 'vendor/m', FALSE, TRUE, '[]',
   '{"min_reuse_recall": 0.8}',
   '{"pairs": 20, "reuse_recall": 0.9, "false_reuse_rate": 0.2, "text_coverage": 1.0, "accuracy": 0.85,
     "disagreements": [{"pair_id": "p1", "reasoning": "long text"}]}',
   '{"total_tokens": 12345, "prompt_tokens": 12000, "completion_tokens": 345}'),
  ('manual__b', '2026-11-06T00:00:00Z', NULL, 'full', 'vendor/m', TRUE, FALSE, '["reuse_recall 0.5 < 0.8"]',
   '{}', '{"pairs": 648}', NULL);
"""


def _conninfo(dbname):
    return (f"host={os.getenv('DB_HOST', 'postgres')} port={os.getenv('DB_PORT', '5432')} dbname={dbname} "
            f"user={os.getenv('DB_USER', 'airflow')} password={os.getenv('DB_PASSWORD', 'airflow')}")


@pytest.fixture
def empty_db(monkeypatch):
    name = f"test_benchmarks_api_{uuid.uuid4().hex[:8]}"
    try:
        admin = psycopg.connect(_conninfo(os.getenv("DB_NAME", "dag_data")), autocommit=True)
    except psycopg.Error:
        pytest.skip("no Postgres reachable")
    admin.execute(f'CREATE DATABASE "{name}"')
    conninfo = _conninfo(name)

    @contextlib.contextmanager
    def connect():
        conn = psycopg.connect(conninfo)
        try:
            yield conn
        finally:
            conn.close()

    monkeypatch.setattr(B, "connect", connect)
    yield conninfo
    admin.execute(f'DROP DATABASE "{name}" WITH (FORCE)')
    admin.close()


@pytest.fixture
def db(empty_db):
    with psycopg.connect(empty_db) as conn:
        conn.execute(EVAL_SCHEMA)
        conn.execute(REUSE_SCHEMA)
    return empty_db


def _client(monkeypatch, signed_in=True):
    monkeypatch.setenv("GITHUB_CLIENT_ID", "cid")
    monkeypatch.setenv("GITHUB_CLIENT_SECRET", "cs")
    monkeypatch.setenv("AUTH_SECRET", SECRET)
    monkeypatch.setenv("REVIEW_ALLOWED_GITHUB_USERS", "naterose")
    c = TestClient(M.app)
    if signed_in:
        c.headers["Authorization"] = f"Bearer {A.make_session_token('naterose', SECRET)}"
    return c


@pytest.fixture
def client(db, monkeypatch):
    return _client(monkeypatch)


def test_nothing_is_shown_without_a_reviewer_sign_in(db, monkeypatch):
    anonymous = _client(monkeypatch, signed_in=False)
    assert anonymous.get("/api/benchmarks").status_code == 401
    assert anonymous.get("/api/benchmarks/primary_paper/runs/2").status_code == 401
    stranger = _client(monkeypatch, signed_in=False)
    stranger.headers["Authorization"] = f"Bearer {A.make_session_token('someone-else', SECRET)}"
    assert stranger.get("/api/benchmarks").status_code in (401, 403)


def test_list_has_every_benchmark_with_its_runs_newest_first(client):
    body = client.get("/api/benchmarks").json()
    by_key = {b["key"]: b for b in body["benchmarks"]}
    assert list(by_key) == ["primary_paper", "reuse_classification"]

    primary = by_key["primary_paper"]
    assert primary["kind"] == "confusion_matrix" and primary["started_with"] == "primary_paper_benchmark"
    assert [r["id"] for r in primary["runs"]] == [2, 1]              # another benchmark's run is not listed here
    newest = primary["runs"][0]
    assert newest["model"] == "vendor/new" and newest["status"] == "finished" and newest["items"] == 3
    assert newest["cost_usd"] == pytest.approx(0.405391) and newest["seconds"] == 483
    assert newest["started_at"].startswith("2026-12-23T10:00:00")
    assert newest["metrics"]["precision"] == 0.9474 and newest["metrics"]["needs_review"] == 38
    assert newest["metrics"]["matrix"]["confirmed"]["right"] == 72

    reuse = by_key["reuse_classification"]
    assert [r["run_id"] for r in reuse["runs"]] == ["manual__b", "manual__a"]
    older = reuse["runs"][1]
    assert older["pair_set"] == "smoke" and older["passed"] is True and older["total_tokens"] == 12345
    assert older["metrics"]["reuse_recall"] == 0.9 and "disagreements" not in older["metrics"]
    assert "usage" not in older
    assert reuse["runs"][0]["total_tokens"] is None and reuse["runs"][0]["failures"] == ["reuse_recall 0.5 < 0.8"]


def test_run_detail_has_every_dataset_with_its_stored_details(client):
    body = client.get("/api/benchmarks/primary_paper/runs/2").json()
    assert body["run"]["id"] == 2 and body["run"]["metrics"]["tp"] == 72
    rows = {r["item_id"]: r for r in body["results"]}
    assert list(rows) == ["DANDI:000020", "DANDI:000028", "DANDI:000050"]
    pick = rows["DANDI:000028"]
    assert pick["outcome"] == "needs_review"                       # the row's column, not a stale key in the detail
    assert pick["answer"] == "10.9/new" and pick["pick"]["title"] == "A new paper" and pick["row"] == "none_confirmed"
    assert pick["reviewer_calls"] == {"10.1152/jn.00105.2020": "not_primary"} and pick["cost_usd"] == 0.0025
    assert rows["DANDI:000050"]["error"] == "LookupFailed: no answer" and rows["DANDI:000050"]["answer"] is None
    assert "detail" not in pick


def test_run_detail_404s(client):
    assert client.get("/api/benchmarks/primary_paper/runs/999").status_code == 404
    assert client.get("/api/benchmarks/primary_paper/runs/3").status_code == 404      # another benchmark's run
    assert client.get("/api/benchmarks/primary_paper/runs/not-a-number").status_code == 422


def test_before_any_run_the_benchmarks_are_listed_with_no_runs(empty_db, monkeypatch):
    c = _client(monkeypatch)
    body = c.get("/api/benchmarks").json()
    assert [(b["key"], b["runs"]) for b in body["benchmarks"]] == [("primary_paper", []), ("reuse_classification", [])]
    assert c.get("/api/benchmarks/primary_paper/runs/1").status_code == 404


def test_the_endpoints_only_read(client, db):
    client.get("/api/benchmarks")
    client.get("/api/benchmarks/primary_paper/runs/2")
    for method in ("post", "put", "delete", "patch"):
        assert getattr(client, method)("/api/benchmarks").status_code == 405
        assert getattr(client, method)("/api/benchmarks/primary_paper/runs/2").status_code == 405
    with psycopg.connect(db) as conn:
        assert conn.execute("SELECT count(*) FROM eval_runs").fetchone()[0] == 3
        assert conn.execute("SELECT count(*) FROM eval_results").fetchone()[0] == 4
