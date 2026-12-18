"""
Review endpoints (api/primary_paper_review.py) against a throwaway Postgres
database: list, detail, a call per paper, adding a DOI, and "no primary paper".
Skipped when no Postgres is reachable. The review tables are created with the
same DDL the DAG uses (copied minimal columns here, since the API image does
not ship the dags package).
"""

import contextlib
import os
import uuid

import psycopg
import pytest
from fastapi.testclient import TestClient

import auth as A
import main as M
import primary_paper_review as R

SECRET = "test-secret"

SCHEMA = """
CREATE TABLE dandi_dataset (id SERIAL, dataset_id TEXT, title TEXT, url TEXT, description TEXT,
                            authors JSONB, dataset_status TEXT);
CREATE TABLE primary_paper_reviews (
    id SERIAL PRIMARY KEY, source TEXT NOT NULL, dataset_id TEXT NOT NULL, status TEXT NOT NULL,
    choice_doi TEXT, confidence INTEGER, reasoning TEXT, model TEXT, reasoning_effort TEXT,
    prompt_version INTEGER, cost_usd NUMERIC(12, 6), usage JSONB, memory JSONB, warnings JSONB,
    error TEXT, error_kind TEXT, dataset_updated_at TIMESTAMP, run_id TEXT, searched_at TIMESTAMPTZ,
    reviewed_by TEXT, reviewed_at TIMESTAMPTZ, review_note TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(), updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (source, dataset_id));
CREATE TABLE primary_paper_candidates (
    id SERIAL PRIMARY KEY, source TEXT NOT NULL, dataset_id TEXT NOT NULL, doi TEXT NOT NULL, title TEXT,
    authors JSONB, year INTEGER, venue TEXT, work_type TEXT, abstract TEXT,
    found_by TEXT[] NOT NULL DEFAULT '{}', evidence JSONB NOT NULL DEFAULT '{}'::jsonb,
    llm_verdict TEXT, llm_note TEXT, is_llm_choice BOOLEAN NOT NULL DEFAULT FALSE,
    review_call TEXT, reviewed_by TEXT, reviewed_at TIMESTAMPTZ, review_note TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(), updated_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE UNIQUE INDEX uq_ppc ON primary_paper_candidates (source, dataset_id, lower(doi));

INSERT INTO dandi_dataset (dataset_id, title, url, authors, dataset_status) VALUES
  ('000001', 'Mouse V1 recordings', 'https://dandiarchive.org/dandiset/000001', '["Doe, Jane"]', 'no_paper'),
  ('000002', 'Rat hippocampus', 'https://dandiarchive.org/dandiset/000002', '[]', 'no_paper');
INSERT INTO primary_paper_reviews (source, dataset_id, status, choice_doi, confidence, reasoning, searched_at) VALUES
  ('DANDI', '000001', 'proposed', '10.1000/a', 9, 'Candidate 1 matches.', now()),
  ('DANDI', '000002', 'none_chosen', NULL, 8, 'Nothing fits.', now() - interval '1 day');
INSERT INTO primary_paper_candidates (source, dataset_id, doi, title, year, found_by, llm_verdict, is_llm_choice) VALUES
  ('DANDI', '000001', '10.1000/a', 'The V1 paper', 2021, '{names_dataset_id,llm_memory}', 'primary', TRUE),
  ('DANDI', '000001', '10.1000/b', 'A related review', 2019, '{author_title_search}', 'related', FALSE),
  ('DANDI', '000002', '10.2000/c', 'Unrelated', 2015, '{author_title_search}', 'unrelated', FALSE);
"""


def _admin_conninfo(dbname):
    return (f"host={os.getenv('DB_HOST', 'postgres')} port={os.getenv('DB_PORT', '5432')} dbname={dbname} "
            f"user={os.getenv('DB_USER', 'airflow')} password={os.getenv('DB_PASSWORD', 'airflow')}")


@pytest.fixture
def db(monkeypatch):
    name = f"test_review_api_{uuid.uuid4().hex[:8]}"
    try:
        admin = psycopg.connect(_admin_conninfo(os.getenv("DB_NAME", "dag_data")), autocommit=True)
    except psycopg.Error:
        pytest.skip("no Postgres reachable")
    admin.execute(f'CREATE DATABASE "{name}"')
    conninfo = _admin_conninfo(name)
    with psycopg.connect(conninfo) as conn:
        conn.execute(SCHEMA)

    @contextlib.contextmanager
    def connect():
        conn = psycopg.connect(conninfo)
        try:
            yield conn
        finally:
            conn.close()

    monkeypatch.setattr(R, "connect", connect)
    monkeypatch.setattr(R, "fetch_openalex_work",
                        lambda doi: {"title": "Added paper", "authors": ["Doe, J."], "year": 2022,
                                     "venue": "eLife", "work_type": "article"})
    yield conninfo
    admin.execute(f'DROP DATABASE "{name}" WITH (FORCE)')
    admin.close()


@pytest.fixture
def client(db, monkeypatch):
    monkeypatch.setenv("GITHUB_CLIENT_ID", "cid")
    monkeypatch.setenv("GITHUB_CLIENT_SECRET", "cs")
    monkeypatch.setenv("AUTH_SECRET", SECRET)
    monkeypatch.setenv("REVIEW_ALLOWED_GITHUB_USERS", "naterose")
    c = TestClient(M.app)
    c.headers["Authorization"] = f"Bearer {A.make_session_token('naterose', SECRET)}"
    return c


def test_review_status_rules():
    assert R.review_status(["primary", None], "proposed") == "confirmed"
    assert R.review_status(["not_primary", "unsure"], "proposed") == "unsure"
    assert R.review_status(["not_primary", None], "proposed") == "proposed"
    assert R.review_status(["not_primary", "not_primary"], "proposed") == "rejected"
    assert R.review_status([None], "none_chosen") == "none_chosen"


@pytest.mark.parametrize("raw,doi", [
    ("https://doi.org/10.1038/S41586-020-03171-X", "10.1038/s41586-020-03171-x"),
    ("doi: 10.1101/2023.01.01.522233.", "10.1101/2023.01.01.522233"),
    ("http://dx.doi.org/10.1523%2Fjneurosci.1009-23.2023", "10.1523/jneurosci.1009-23.2023"),
    ("not a doi", None),
    ("", None),
])
def test_normalize_doi(raw, doi):
    assert R.normalize_doi(raw) == doi


def test_list_orders_proposals_first_and_counts(client):
    r = client.get("/api/reviews/primary-papers", params={"source": "DANDI"}).json()
    assert r["counts"] == {"proposed": 1, "none_chosen": 1}
    assert [i["dataset_id"] for i in r["items"]] == ["000001", "000002"]
    first = r["items"][0]
    assert first["dataset_title"] == "Mouse V1 recordings"
    assert first["choice_title"] == "The V1 paper"
    assert first["choice_found_by"] == ["names_dataset_id", "llm_memory"]
    assert first["candidates"] == 2
    only = client.get("/api/reviews/primary-papers", params={"status": "none_chosen"}).json()
    assert [i["dataset_id"] for i in only["items"]] == ["000002"]
    found = client.get("/api/reviews/primary-papers", params={"search": "related review"}).json()
    assert [i["dataset_id"] for i in found["items"]] == ["000001"]


def test_list_all_archives_and_archive_counts(client):
    r = client.get("/api/reviews/primary-papers", params={"source": "all"}).json()
    assert r["archive_counts"] == {"DANDI": 2, "OpenNeuro": 0, "CRCNS": 0, "SPARC": 0}
    assert {(i["source"], i["dataset_id"]) for i in r["items"]} == {("DANDI", "000001"), ("DANDI", "000002")}
    assert r["items"][0]["dataset_title"] == "Mouse V1 recordings"
    empty = client.get("/api/reviews/primary-papers", params={"source": "OpenNeuro"}).json()
    assert empty["total"] == 0 and empty["counts"] == {}
    assert client.get("/api/reviews/primary-papers", params={"source": "Nope"}).status_code == 400


def test_list_sorts_and_names_the_confirmed_paper(client):
    by_dataset = client.get("/api/reviews/primary-papers", params={"sort": "dataset"}).json()
    assert [i["dataset_id"] for i in by_dataset["items"]] == ["000001", "000002"]
    assert client.get("/api/reviews/primary-papers", params={"sort": "nope"}).status_code == 422
    client.post("/api/reviews/primary-papers/DANDI/000002/calls",
                json={"doi": "10.2000/c", "call": "primary", "note": ""})
    reviewed = client.get("/api/reviews/primary-papers", params={"sort": "reviewed"}).json()["items"]
    assert reviewed[0]["dataset_id"] == "000002"
    assert reviewed[0]["confirmed_title"] == "Unrelated"
    assert reviewed[0]["reviewed_by"] == "naterose"


def test_detail_puts_the_choice_first(client):
    d = client.get("/api/reviews/primary-papers/DANDI/000001").json()
    assert d["dataset"]["title"] == "Mouse V1 recordings"
    assert [c["doi"] for c in d["candidates"]] == ["10.1000/a", "10.1000/b"]
    assert d["review"]["reasoning"] == "Candidate 1 matches."
    assert client.get("/api/reviews/primary-papers/DANDI/999999").status_code == 404


def test_confirm_then_clear(client):
    d = client.post("/api/reviews/primary-papers/DANDI/000001/calls",
                    json={"doi": "https://doi.org/10.1000/A", "call": "primary", "note": "Methods match"}).json()
    assert d["review"]["status"] == "confirmed"
    assert d["review"]["reviewed_by"] == "naterose"
    a = next(c for c in d["candidates"] if c["doi"] == "10.1000/a")
    assert (a["review_call"], a["reviewed_by"], a["review_note"]) == ("primary", "naterose", "Methods match")
    d = client.post("/api/reviews/primary-papers/DANDI/000001/calls", json={"doi": "10.1000/a", "call": None}).json()
    assert d["review"]["status"] == "proposed"
    assert d["review"]["reviewed_by"] is None


def test_rejecting_every_paper_rejects_the_dataset(client):
    url = "/api/reviews/primary-papers/DANDI/000001/calls"
    assert client.post(url, json={"doi": "10.1000/a", "call": "not_primary"}).json()["review"]["status"] == "proposed"
    assert client.post(url, json={"doi": "10.1000/b", "call": "not_primary"}).json()["review"]["status"] == "rejected"
    assert client.post(url, json={"doi": "10.1000/b", "call": "unsure"}).json()["review"]["status"] == "unsure"


def test_bad_calls_are_refused(client):
    url = "/api/reviews/primary-papers/DANDI/000001/calls"
    assert client.post(url, json={"doi": "10.1000/a", "call": "maybe"}).status_code == 400
    assert client.post(url, json={"doi": "nope", "call": "primary"}).status_code == 400
    assert client.post(url, json={"doi": "10.9000/zzz", "call": "primary"}).status_code == 404
    assert client.post("/api/reviews/primary-papers/Kaggle/1/calls",
                       json={"doi": "10.1000/a", "call": "primary"}).status_code == 400


def test_add_a_missed_paper(client):
    d = client.post("/api/reviews/primary-papers/DANDI/000002/candidates",
                    json={"doi": "https://doi.org/10.7554/eLife.1", "note": "From the lab site"}).json()
    added = next(c for c in d["candidates"] if c["doi"] == "10.7554/elife.1")
    assert added["found_by"] == ["reviewer_added"]
    assert added["review_call"] == "primary"
    assert added["title"] == "Added paper"
    assert d["review"]["status"] == "confirmed"
    # Adding one that is already a candidate keeps how it was found.
    d = client.post("/api/reviews/primary-papers/DANDI/000002/candidates", json={"doi": "10.2000/c"}).json()
    c = next(c for c in d["candidates"] if c["doi"] == "10.2000/c")
    assert c["found_by"] == ["author_title_search", "reviewer_added"]
    assert c["title"] == "Unrelated"


def test_no_primary_paper(client):
    d = client.post("/api/reviews/primary-papers/DANDI/000002/no-primary-paper", json={"note": "Methods dataset"}).json()
    assert d["review"]["status"] == "rejected"
    assert d["review"]["review_note"] == "Methods dataset"
    assert {c["review_call"] for c in d["candidates"]} == {"not_primary"}
    client.post("/api/reviews/primary-papers/DANDI/000001/calls", json={"doi": "10.1000/a", "call": "primary"})
    refused = client.post("/api/reviews/primary-papers/DANDI/000001/no-primary-paper", json={})
    assert refused.status_code == 409
    assert refused.json()["detail"] == "A paper is called primary; clear that call first"


def test_no_primary_paper_is_refused_while_a_paper_is_unsure(client):
    """B8: the dataset used to be closed as rejected with an open question on it."""
    calls = "/api/reviews/primary-papers/DANDI/000001/calls"
    no_paper = "/api/reviews/primary-papers/DANDI/000001/no-primary-paper"
    d = client.post(calls, json={"doi": "10.1000/b", "call": "unsure", "note": "check with the lab"}).json()
    assert d["review"]["status"] == "unsure"

    refused = client.post(no_paper, json={"note": "none of these"})
    assert refused.status_code == 409
    assert refused.json()["detail"] == ("A paper is still marked unsure: “A related review”. "
                                        "Call it primary or not primary, or clear the call, first.")
    # Nothing was written: the other paper is still uncalled, the dataset still unsure, no note.
    d = client.get("/api/reviews/primary-papers/DANDI/000001").json()
    assert d["review"]["status"] == "unsure" and d["review"]["review_note"] is None
    assert {c["doi"]: c["review_call"] for c in d["candidates"]} == {"10.1000/a": None, "10.1000/b": "unsure"}
    assert next(c for c in d["candidates"] if c["doi"] == "10.1000/b")["review_note"] == "check with the lab"

    # Once the unsure call is settled it goes through, and the status is what the calls say.
    client.post(calls, json={"doi": "10.1000/b", "call": "not_primary"})
    d = client.post(no_paper, json={"note": "none of these"}).json()
    assert d["review"]["status"] == "rejected" and d["review"]["review_note"] == "none of these"
    assert {c["review_call"] for c in d["candidates"]} == {"not_primary"}
    assert R.review_status([c["review_call"] for c in d["candidates"]], "proposed") == d["review"]["status"]
    # The next call on a paper no longer flips the dataset to a status it should have had all along.
    d = client.post(calls, json={"doi": "10.1000/a", "call": "not_primary", "note": "again"}).json()
    assert d["review"]["status"] == "rejected"


def test_clearing_the_unsure_call_also_lets_no_primary_paper_through(client):
    calls = "/api/reviews/primary-papers/DANDI/000001/calls"
    client.post(calls, json={"doi": "10.1000/a", "call": "unsure"})
    assert client.post("/api/reviews/primary-papers/DANDI/000001/no-primary-paper", json={}).status_code == 409
    client.post(calls, json={"doi": "10.1000/a", "call": None})
    d = client.post("/api/reviews/primary-papers/DANDI/000001/no-primary-paper", json={}).json()
    assert d["review"]["status"] == "rejected"
    assert {c["review_call"] for c in d["candidates"]} == {"not_primary"}


def test_a_primary_call_is_named_before_an_unsure_one(client):
    calls = "/api/reviews/primary-papers/DANDI/000001/calls"
    client.post(calls, json={"doi": "10.1000/a", "call": "primary"})
    client.post(calls, json={"doi": "10.1000/b", "call": "unsure"})
    refused = client.post("/api/reviews/primary-papers/DANDI/000001/no-primary-paper", json={})
    assert refused.status_code == 409 and "called primary" in refused.json()["detail"]


def test_no_primary_paper_on_a_dataset_with_no_papers(client, db):
    with psycopg.connect(db) as conn:
        conn.execute("INSERT INTO primary_paper_reviews (source, dataset_id, status) VALUES ('DANDI', '000009', 'no_candidates')")
    d = client.post("/api/reviews/primary-papers/DANDI/000009/no-primary-paper", json={"note": "asked the lab"}).json()
    assert d["review"]["status"] == "rejected" and d["review"]["reviewed_by"] == "naterose"
    assert d["candidates"] == []
    assert client.post("/api/reviews/primary-papers/DANDI/999999/no-primary-paper", json={}).status_code == 404


def test_unsure_blocks_message_names_the_papers():
    tail = "Call it primary or not primary, or clear the call, first."
    assert R.unsure_blocks_message([{"doi": "10.1/a", "title": "  The   V1\n paper "}]) == \
        f"A paper is still marked unsure: “The V1 paper”. {tail}"
    assert R.unsure_blocks_message([{"doi": "10.1/a", "title": None}]) == f"A paper is still marked unsure: “10.1/a”. {tail}"
    five = [{"doi": f"10.1/{c}", "title": c.upper()} for c in "abcde"]
    assert R.unsure_blocks_message(five) == ("5 papers are still marked unsure: “A”; “B”; “C” and 2 more. "
                                             "Call each primary or not primary, or clear the call, first.")
    long = R.unsure_blocks_message([{"doi": "10.1/a", "title": "word " * 40}])
    assert "…”" in long and len(long) < 200


REMOVALS = """
CREATE TABLE primary_paper_removals (
    id SERIAL PRIMARY KEY, source TEXT NOT NULL, dataset_id TEXT NOT NULL, doi TEXT NOT NULL, doi_source TEXT,
    review_call TEXT, called_by TEXT, called_at TIMESTAMPTZ, call_note TEXT,
    citations INTEGER NOT NULL DEFAULT 0, classifications INTEGER NOT NULL DEFAULT 0, run_id TEXT,
    removed_at TIMESTAMPTZ NOT NULL DEFAULT now());
INSERT INTO primary_paper_removals (source, dataset_id, doi, review_call, called_by) VALUES
  ('DANDI', '000001', '10.1000/B', 'not_primary', 'naterose');
"""


def test_call_filter_lists_the_papers_called_not_primary(client, db):
    url = "/api/reviews/primary-papers"
    # 000001 has one paper confirmed and another called not primary: it is confirmed, and still listed here.
    client.post(f"{url}/DANDI/000001/calls", json={"doi": "10.1000/a", "call": "primary"})
    client.post(f"{url}/DANDI/000001/calls", json={"doi": "10.1000/b", "call": "not_primary", "note": "A review"})
    r = client.get(url, params={"call": "not_primary"}).json()
    assert r["call_counts"] == {"primary": 1, "not_primary": 1}
    assert r["total"] == 1
    item = r["items"][0]
    assert (item["dataset_id"], item["status"]) == ("000001", "confirmed")
    assert (item["called_doi"], item["called_title"], item["called_by"]) == ("10.1000/b", "A related review", "naterose")
    assert item["called_at"] and (item["called_papers"], item["called_removed"]) == (1, 0)
    # Without the filter the row carries no call columns; an unknown call is refused.
    plain = client.get(url).json()["items"][0]
    assert plain["called_doi"] is None and plain["called_papers"] is None
    assert client.get(url, params={"call": "maybe"}).status_code == 422
    assert client.get(url, params={"call": "unsure"}).json()["total"] == 0

    # The apply run has taken 10.1000/b off the site.
    with psycopg.connect(db) as conn:
        conn.execute(REMOVALS)
    assert client.get(url, params={"call": "not_primary"}).json()["items"][0]["called_removed"] == 1
    d = client.get(f"{url}/DANDI/000001").json()
    removed = {c["doi"]: c["removed_at"] for c in d["candidates"]}
    assert removed["10.1000/a"] is None and removed["10.1000/b"]
    # Called primary again: it goes back on the site, so the old removal is not shown.
    d = client.post(f"{url}/DANDI/000001/calls", json={"doi": "10.1000/b", "call": "primary"}).json()
    assert {c["doi"]: c["removed_at"] for c in d["candidates"]} == {"10.1000/a": None, "10.1000/b": None}
    assert client.get(url, params={"call": "not_primary"}).json()["total"] == 0


def test_dataset_people_leads_with_authors_and_drops_organisations():
    contributors = [
        {"name": "National Institutes of Health (NIH)", "roles": ["dcite:Funder"]},
        {"name": "Allen Institute", "roles": ["dcite:Affiliation"]},
        {"name": "Amaya, Avalon", "roles": ["dcite:DataCollector"]},
        {"name": "Richards, Blake", "roles": ["dcite:ContactPerson", "dcite:Author"]},
        {"name": "Richards, Blake", "roles": ["dcite:Author"]},
    ]
    assert R.dataset_people(contributors) == ["Richards, Blake", "Amaya, Avalon"]
    assert R.dataset_people(None) == []
