"""
utils.primary_paper_reviews against a real Postgres: a throwaway database made
for the test (never dag_data). Skipped when no Postgres is reachable (run it
inside the local Airflow containers).
"""

import uuid

import pytest

psycopg2 = pytest.importorskip("psycopg2")

from utils import primary_paper_reviews as R
from utils.environment import get_database_config
from utils.find_reuse_review_calls import REVIEW_CALLS

PV = 1


def _connect(dbname=None):
    cfg = get_database_config()
    return psycopg2.connect(host=cfg["host"], port=cfg["port"], user=cfg["user"], password=cfg["password"],
                            dbname=dbname or cfg["database"], connect_timeout=3)


@pytest.fixture
def cur():
    try:
        admin = _connect()
    except Exception as e:  # no Postgres here
        pytest.skip(f"no Postgres: {e}")
    admin.autocommit = True
    name = f"pps_test_{uuid.uuid4().hex[:8]}"
    admin.cursor().execute(f"CREATE DATABASE {name};")
    conn = _connect(name)
    conn.autocommit = True
    c = conn.cursor()
    c.execute(
        """
        CREATE TABLE dandi_dataset (id SERIAL PRIMARY KEY, dataset_id VARCHAR(255) UNIQUE, title TEXT,
            description TEXT, full_description TEXT, authors JSONB, contributors JSONB,
            created_at TIMESTAMP, updated_at TIMESTAMP, dataset_status TEXT);
        INSERT INTO dandi_dataset (dataset_id, title, description, updated_at, dataset_status) VALUES
            ('000001', 'Never searched', 'd', '2026-01-01', 'no_paper'),
            ('000002', 'Has a paper', 'd', '2026-01-01', 'mapped'),
            ('000003', 'Searched already', 'd', '2026-01-01', 'no_paper'),
            ('000028', 'Ben rejected its pick', 'd', '2026-01-01', 'no_paper'),
            ('000020', 'Ben confirmed one', 'd', '2026-01-01', 'no_paper');
        """
    )
    R.ensure_review_tables(c)
    try:
        yield c
    finally:
        conn.close()
        admin.cursor().execute(f"DROP DATABASE {name};")
        admin.close()


def _result(status="proposed", choice="10.1/a", cands=None):
    cands = cands if cands is not None else [
        {"doi": "10.1/a", "found_by": ["author_title_search"], "evidence": {"author_title_search": {}},
         "title": "A", "authors": ["X"], "year": 2020, "llm_verdict": "primary", "is_llm_choice": True},
        {"doi": "10.1/b", "found_by": ["names_dataset_id"], "evidence": {"names_dataset_id": {}},
         "title": "B", "llm_verdict": "related", "is_llm_choice": False},
    ]
    return {"status": status, "candidates": cands, "choice_doi": choice, "confidence": 8, "reasoning": "r",
            "cost_usd": 0.002, "usage": {"cost": 0.002}, "memory": {"outcome": "not_found"}, "warnings": []}


def _save(cur, ds, result, updated="2026-01-01"):
    R.save_proposal(cur, "DANDI", ds, result, model="m/x", reasoning_effort="medium", prompt_version=PV,
                    dataset_updated_at=updated, run_id="run1")


def test_seed_loads_every_call_once(cur):
    first = R.seed_find_reuse_review(cur)
    assert first["reviews"] == len(REVIEW_CALLS) == 163
    assert first["candidates"] == sum(len(v) for v in REVIEW_CALLS.values())
    assert R.seed_find_reuse_review(cur) == {"reviews": 0, "candidates": 0}
    cur.execute("SELECT status, count(*) FROM primary_paper_reviews GROUP BY 1")
    counts = dict(cur.fetchall())
    assert counts[R.STATUS_CONFIRMED] == 86 and sum(counts.values()) == 163
    assert R.rejected_dois(cur, "DANDI", "000028") == ["10.1152/jn.00105.2020"]


def test_selection_rules(cur):
    R.seed_find_reuse_review(cur)
    _save(cur, "000003", _result())
    picked = [r["dataset_id"] for r in R.select_datasets(cur, "DANDI", prompt_version=PV)]
    # 000002 has a paper, 000003 was searched with this prompt, 000020 is confirmed.
    # 000028 was only reviewed by find_reuse, never searched by us, so it is due.
    assert picked == ["000001", "000028"]

    cur.execute("UPDATE dandi_dataset SET updated_at = '2026-02-01' WHERE dataset_id = '000003'")
    assert "000003" in [r["dataset_id"] for r in R.select_datasets(cur, "DANDI", prompt_version=PV)]
    assert "000003" in [r["dataset_id"] for r in R.select_datasets(cur, "DANDI", prompt_version=PV + 1)]
    everything = [r["dataset_id"] for r in R.select_datasets(cur, "DANDI", prompt_version=PV, rerun_existing=True)]
    assert "000020" not in everything and "000002" not in everything
    assert [r["dataset_id"] for r in R.select_datasets(cur, "DANDI", prompt_version=PV,
                                                       dataset_ids=["000001"])] == ["000001"]


def test_save_keeps_reviewed_candidates_and_replaces_the_rest(cur):
    R.seed_find_reuse_review(cur)
    _save(cur, "000028", _result())
    cur.execute("SELECT lower(doi), review_call, is_llm_choice, found_by FROM primary_paper_candidates "
                "WHERE dataset_id = '000028'")
    rows = sorted(cur.fetchall())
    assert rows == [("10.1/a", None, True, ["author_title_search"]),
                    ("10.1/b", None, False, ["names_dataset_id"]),
                    ("10.1152/jn.00105.2020", "not_primary", False, ["find_reuse_review"])]
    # Papers nobody has called put the dataset back in the queue; who called the earlier one stays.
    cur.execute("SELECT status, choice_doi, reviewed_by FROM primary_paper_reviews WHERE dataset_id = '000028'")
    assert cur.fetchone() == ("proposed", "10.1/a", "find_reuse review (e9989ab)")

    # A second search drops unreviewed candidates it no longer finds.
    _save(cur, "000028", _result(cands=[{"doi": "10.1/A", "found_by": ["llm_memory"], "evidence": {"llm_memory": {}},
                                         "is_llm_choice": True}]))
    cur.execute("SELECT lower(doi), found_by FROM primary_paper_candidates WHERE dataset_id = '000028'")
    assert sorted(cur.fetchall()) == [("10.1/a", ["llm_memory"]), ("10.1152/jn.00105.2020", ["find_reuse_review"])]


def _review(cur, ds):
    cur.execute("SELECT status, reviewed_by, review_note FROM primary_paper_reviews WHERE dataset_id = %s", (ds,))
    return cur.fetchone()


def test_search_keeps_a_person_s_no_primary_paper(cur):
    """The review tab's "no primary paper": every paper not_primary, status rejected, a note."""
    _save(cur, "000001", _result())
    cur.execute("UPDATE primary_paper_candidates SET review_call = 'not_primary', reviewed_by = 'nate', "
                "reviewed_at = now() WHERE dataset_id = '000001'")
    cur.execute("UPDATE primary_paper_reviews SET status = 'rejected', reviewed_by = 'nate', reviewed_at = now(), "
                "review_note = 'asked the lab: no paper' WHERE dataset_id = '000001'")
    assert sorted(R.rejected_dois(cur, "DANDI", "000001")) == ["10.1/a", "10.1/b"]

    # The archive changed the dataset; the next search finds nothing new (rejected DOIs are excluded).
    _save(cur, "000001", _result(status="no_candidates", choice=None, cands=[]), updated="2026-02-01")
    assert _review(cur, "000001") == ("rejected", "nate", "asked the lab: no paper")

    # A later search finds a paper nobody has called: back in the queue, the note and name kept.
    new = [{"doi": "10.1/new", "found_by": ["llm_memory"], "evidence": {"llm_memory": {}}, "is_llm_choice": True}]
    _save(cur, "000001", _result(choice="10.1/new", cands=new), updated="2026-03-01")
    assert _review(cur, "000001") == ("proposed", "nate", "asked the lab: no paper")


def test_search_keeps_no_primary_paper_on_a_dataset_without_candidates(cur):
    _save(cur, "000001", _result(status="no_candidates", choice=None, cands=[]))
    cur.execute("UPDATE primary_paper_reviews SET status = 'rejected', reviewed_by = 'nate', reviewed_at = now() "
                "WHERE dataset_id = '000001'")
    _save(cur, "000001", _result(status="no_candidates", choice=None, cands=[]), updated="2026-02-01")
    assert _review(cur, "000001") == ("rejected", "nate", None)
    # Never reviewed: the search's own status stands.
    _save(cur, "000003", _result(status="no_candidates", choice=None, cands=[]))
    assert _review(cur, "000003") == ("no_candidates", None, None)


def test_search_keeps_an_unsure_call(cur):
    _save(cur, "000001", _result())
    cur.execute("UPDATE primary_paper_candidates SET review_call = 'unsure', reviewed_by = 'nate', reviewed_at = now() "
                "WHERE dataset_id = '000001' AND doi = '10.1/a'")
    cur.execute("UPDATE primary_paper_reviews SET status = 'unsure', reviewed_by = 'nate', reviewed_at = now() "
                "WHERE dataset_id = '000001'")
    _save(cur, "000001", _result(), updated="2026-02-01")  # finds the same two papers again
    assert _review(cur, "000001") == ("unsure", "nate", None)
    cur.execute("SELECT review_call FROM primary_paper_candidates WHERE dataset_id = '000001' AND doi = '10.1/a'")
    assert cur.fetchone() == ("unsure",)


def test_a_confirmation_made_during_a_search_survives_its_save(cur):
    _save(cur, "000001", _result())
    _call(cur, "000001", "10.1/a", "primary")  # the reviewer confirms while the search is still running
    _save(cur, "000001", _result())            # the search's save lands afterwards
    assert _review(cur, "000001") == ("confirmed", "naterose", None)
    assert [r["dataset_id"] for r in R.datasets_to_apply(cur, "DANDI")] == ["000001"]


def test_failed_search_does_not_touch_a_person_s_status(cur):
    R.seed_find_reuse_review(cur)
    _save(cur, "000028", {"status": "error", "candidates": [], "error": "HTTP 500", "error_kind": "http_error"})
    cur.execute("SELECT status, error FROM primary_paper_reviews WHERE dataset_id = '000028'")
    assert cur.fetchone() == ("rejected", "HTTP 500")
    cur.execute("SELECT count(*) FROM primary_paper_candidates WHERE dataset_id = '000028'")
    assert cur.fetchone()[0] == 1

    _save(cur, "000001", {"status": "error", "candidates": [], "error": "boom", "error_kind": "exception"})
    cur.execute("SELECT status FROM primary_paper_reviews WHERE dataset_id = '000001'")
    assert cur.fetchone()[0] == "error"
    assert "000001" in [r["dataset_id"] for r in R.select_datasets(cur, "DANDI", prompt_version=PV)]


def test_a_failed_lookup_is_searched_again_and_a_real_negative_is_not(cur):
    """B6: an outage used to be saved as no_candidates, which is never searched again."""
    from utils import primary_paper_search as P

    outage = P._lookup_error("Europe PMC search for DANDI 000001: HTTP 503 (status=503)", {}, fatal=False)
    _save(cur, "000001", outage)
    cur.execute("SELECT status, error_kind, error FROM primary_paper_reviews WHERE dataset_id = '000001'")
    assert cur.fetchone() == ("error", "lookup_failed", "Europe PMC search for DANDI 000001: HTTP 503 (status=503)")
    assert "000001" in [r["dataset_id"] for r in R.select_datasets(cur, "DANDI", prompt_version=PV)]

    # Next week the services answer and find nothing: settled, and the error is cleared.
    _save(cur, "000001", _result(status="no_candidates", choice=None, cands=[]))
    cur.execute("SELECT status, error_kind, error FROM primary_paper_reviews WHERE dataset_id = '000001'")
    assert cur.fetchone() == ("no_candidates", None, None)
    assert "000001" not in [r["dataset_id"] for r in R.select_datasets(cur, "DANDI", prompt_version=PV)]


def test_an_outage_on_a_reviewed_dataset_keeps_the_review_and_is_retried(cur):
    """A dataset a person closed, changed in the archive, then hit by an outage: still closed, still due."""
    _save(cur, "000001", _result())
    cur.execute("UPDATE primary_paper_candidates SET review_call = 'not_primary', reviewed_by = 'nate', "
                "reviewed_at = now() WHERE dataset_id = '000001'")
    cur.execute("UPDATE primary_paper_reviews SET status = 'rejected', reviewed_by = 'nate', reviewed_at = now() "
                "WHERE dataset_id = '000001'")
    assert "000001" not in [r["dataset_id"] for r in R.select_datasets(cur, "DANDI", prompt_version=PV)]
    cur.execute("UPDATE dandi_dataset SET updated_at = '2026-02-01' WHERE dataset_id = '000001'")
    from utils import primary_paper_search as P
    _save(cur, "000001", P._lookup_error("OpenAlex lookup of 10.1/a: Timeout (status=None)", {}, fatal=False),
          updated="2026-02-01")
    cur.execute("SELECT status, reviewed_by, error_kind FROM primary_paper_reviews WHERE dataset_id = '000001'")
    assert cur.fetchone() == ("rejected", "nate", "lookup_failed")
    cur.execute("SELECT count(*) FROM primary_paper_candidates WHERE dataset_id = '000001' AND review_call = 'not_primary'")
    assert cur.fetchone()[0] == 2
    # The failed search did not record the archive's new date, so the dataset is still due.
    assert "000001" in [r["dataset_id"] for r in R.select_datasets(cur, "DANDI", prompt_version=PV)]


def test_search_batch_saves_every_result_then_fails_on_a_fatal_error(cur, monkeypatch):
    """The DAG's own task: a spent quota is saved as error and fails the batch; the other datasets are saved too."""
    import contextlib

    from airflow.exceptions import AirflowFailException

    import primary_paper_search as dag_file  # dags/primary_paper_search.py
    from utils import primary_paper_search as P

    dbname = cur.connection.info.dbname

    @contextlib.contextmanager
    def throwaway():
        conn = _connect(dbname)
        try:
            yield conn
        finally:
            conn.close()

    def fake_propose(session, ctx, **kw):
        if ctx["dataset_id"] == "000001":
            return P._lookup_error("api.openalex.org returned HTTP 429 with Retry-After=40000s", {}, fatal=True)
        return P._result("no_candidates", [], cost_usd=0.001)

    monkeypatch.setattr(dag_file, "get_db_connection", throwaway)
    monkeypatch.setattr(dag_file, "propose_for_dataset", fake_propose)
    batch = [{"source": "DANDI", "dataset_id": "000001"}, {"source": "DANDI", "dataset_id": "000003"}]
    params = {"model": "m/x", "reasoning_effort": "none", "workers": 1}
    with pytest.raises(AirflowFailException, match="Fatal API error in batch 0"):
        dag_file.search_batch(batch=batch, batch_index=0, params=params, run_id="r1")
    cur.execute("SELECT dataset_id, status, error_kind FROM primary_paper_reviews ORDER BY 1")
    assert cur.fetchall() == [("000001", "error", "quota_exhausted"), ("000003", "no_candidates", None)]
    # The failed one is due again; the one that got an answer is settled.
    due = [r["dataset_id"] for r in R.select_datasets(cur, "DANDI", prompt_version=PV)]
    assert "000001" in due and "000003" not in due

    # A batch with only non-fatal errors finishes, so the rest of the run goes on.
    monkeypatch.setattr(dag_file, "propose_for_dataset",
                        lambda session, ctx, **kw: P._lookup_error("Europe PMC search: Timeout", {}, fatal=False))
    summary = dag_file.search_batch(batch=[{"source": "DANDI", "dataset_id": "000001"}], batch_index=1,
                                    params=params, run_id="r2")
    assert summary["by_status"] == {"error": 1}


def test_record_run(cur):
    R.record_run(cur, {"run_id": "r1", "started_at": None, "archives": ["DANDI"], "model": "m/x",
                       "prompt_version": PV, "datasets": 3, "by_status": {"proposed": 3}, "cost_usd": 0.01,
                       "telemetry": {}, "failed_batches": []})
    cur.execute("SELECT datasets, by_status FROM primary_paper_search_runs WHERE run_id = 'r1'")
    assert cur.fetchone() == (3, {"proposed": 3})


def test_known_calls_include_the_resolver_exclusions(cur):
    from utils.paper_resolution import EXCLUDED_PRIMARY_PAPERS
    cur.execute("INSERT INTO dandi_dataset (dataset_id, title, updated_at, dataset_status) "
                "VALUES ('000336', 'Dendritic coupling', '2026-01-01', 'no_paper')")
    # The search found an excluded paper before the exclusions were loaded.
    _save(cur, "000336", _result(cands=[{"doi": "10.1038/s41597-023-02214-y", "found_by": ["author_title_search"],
                                         "evidence": {"author_title_search": {}}, "is_llm_choice": True}],
                                 choice="10.1038/s41597-023-02214-y"))
    added = R.seed_known_calls(cur)
    assert added["candidates"] == sum(len(v) for v in REVIEW_CALLS.values()) + \
        sum(len(v) for v in EXCLUDED_PRIMARY_PAPERS.values())
    assert sorted(R.rejected_dois(cur, "DANDI", "000336")) == sorted(EXCLUDED_PRIMARY_PAPERS["000336"])
    cur.execute("SELECT found_by, reviewed_by FROM primary_paper_candidates "
                "WHERE dataset_id = '000336' AND doi = '10.1038/s41597-023-02214-y'")
    found_by, reviewed_by = cur.fetchone()
    assert set(found_by) == {"author_title_search", "exclusion_list"} and reviewed_by == R.EXCLUSION_REVIEWER
    # Every paper of the dataset is now refused, so it no longer waits as an AI pick.
    assert _review(cur, "000336") == ("rejected", R.EXCLUSION_REVIEWER, None)
    # The next search clears the model's old verdict on the now-rejected paper.
    _save(cur, "000336", _result(cands=[{"doi": "10.1/new", "found_by": ["llm_memory"], "evidence": {},
                                         "is_llm_choice": True, "llm_verdict": "primary"}], choice="10.1/new"))
    cur.execute("SELECT lower(doi), is_llm_choice, llm_verdict FROM primary_paper_candidates "
                "WHERE dataset_id = '000336' AND (is_llm_choice OR llm_verdict IS NOT NULL)")
    assert cur.fetchall() == [("10.1/new", True, "primary")]
    assert R.seed_known_calls(cur) == {"reviews": 0, "candidates": 0}


def test_a_person_s_call_beats_a_known_call(cur):
    R.seed_find_reuse_review(cur)
    cur.execute("UPDATE primary_paper_candidates SET review_call = 'primary', reviewed_by = 'nate' "
                "WHERE dataset_id = '000028'")
    R.seed_find_reuse_review(cur)
    cur.execute("SELECT review_call, reviewed_by FROM primary_paper_candidates WHERE dataset_id = '000028'")
    assert cur.fetchone() == ("primary", "nate")


def _clear_call(cur, ds, doi):
    """What the review tab writes when a reviewer clears the only call on a dataset."""
    cur.execute(f"UPDATE {R.CANDIDATES_TABLE} SET review_call = NULL, reviewed_by = NULL, reviewed_at = NULL "
                "WHERE source = 'DANDI' AND dataset_id = %s AND doi = %s", (ds, doi))
    cur.execute(f"UPDATE {R.REVIEWS_TABLE} SET status = 'none_chosen', reviewed_by = NULL, reviewed_at = NULL "
                "WHERE source = 'DANDI' AND dataset_id = %s", (ds,))


def _calls(cur, ds):
    cur.execute(f"SELECT lower(doi), review_call FROM {R.CANDIDATES_TABLE} WHERE dataset_id = %s ORDER BY 1", (ds,))
    return cur.fetchall()


def test_a_cleared_imported_call_is_not_put_back(cur):
    R.seed_known_calls(cur)
    assert _calls(cur, "000028") == [("10.1152/jn.00105.2020", "not_primary")]
    _clear_call(cur, "000028", "10.1152/jn.00105.2020")

    # The next weekly run loads the known calls again: the cleared one stays cleared.
    assert R.seed_known_calls(cur) == {"reviews": 0, "candidates": 0}
    assert _calls(cur, "000028") == [("10.1152/jn.00105.2020", None)]
    assert _review(cur, "000028") == ("none_chosen", None, None)

    # A search that finds nothing keeps the paper, uncalled, and does not say "no papers found".
    _save(cur, "000028", _result(status="no_candidates", choice=None, cands=[]), updated="2026-02-01")
    assert _calls(cur, "000028") == [("10.1152/jn.00105.2020", None)]
    assert _review(cur, "000028") == ("none_chosen", None, None)
    assert R.seed_known_calls(cur) == {"reviews": 0, "candidates": 0}
    assert _calls(cur, "000028") == [("10.1152/jn.00105.2020", None)]

    # A call a reviewer changed, rather than cleared, is also left alone.
    cur.execute(f"UPDATE {R.CANDIDATES_TABLE} SET review_call = 'primary', reviewed_by = 'nate' "
                "WHERE dataset_id = '000020'")
    cur.execute(f"UPDATE {R.CANDIDATES_TABLE} SET review_call = NULL, reviewed_by = NULL WHERE dataset_id = '000020'")
    R.seed_known_calls(cur)
    assert _calls(cur, "000020") == [("10.1016/j.cell.2020.09.057", None)]


def test_a_known_call_on_a_paper_the_search_found_sets_the_status(cur):
    """The search ran before the known calls were loaded and proposed the very papers they cover."""
    for ds, doi in (("000028", "10.1152/JN.00105.2020"), ("000020", "10.1016/j.cell.2020.09.057")):
        _save(cur, ds, _result(choice=doi, cands=[{"doi": doi, "found_by": ["author_title_search"],
                                                    "evidence": {"author_title_search": {}}, "is_llm_choice": True}]))
        assert _review(cur, ds) == ("proposed", None, None)
    # A dataset the search covered whose paper no known list mentions.
    _save(cur, "000001", _result())

    added = R.seed_find_reuse_review(cur)
    assert added["reviews"] == len(REVIEW_CALLS) - 2

    reviewer = "find_reuse review (e9989ab)"
    assert _calls(cur, "000028") == [("10.1152/jn.00105.2020", "not_primary")]
    assert _review(cur, "000028") == ("rejected", reviewer, None)
    assert _calls(cur, "000020") == [("10.1016/j.cell.2020.09.057", "primary")]
    assert _review(cur, "000020") == ("confirmed", reviewer, None)
    assert [r["dataset_id"] for r in R.datasets_to_apply(cur, "DANDI")].count("000020") == 1
    # The search's own fields stay, and so does a dataset no known call touches.
    cur.execute(f"SELECT choice_doi, model FROM {R.REVIEWS_TABLE} WHERE dataset_id = '000020'")
    assert cur.fetchone() == ("10.1016/j.cell.2020.09.057", "m/x")
    assert _review(cur, "000001") == ("proposed", None, None)

    # A second load changes nothing, and neither does a reviewer's name already there.
    cur.execute(f"UPDATE {R.REVIEWS_TABLE} SET reviewed_by = 'nate' WHERE dataset_id = '000020'")
    assert R.seed_find_reuse_review(cur) == {"reviews": 0, "candidates": 0}
    assert _review(cur, "000020") == ("confirmed", "nate", None)


def test_a_search_without_authors_keeps_the_saved_ones(cur):
    _save(cur, "000001", _result())
    _call(cur, "000001", "10.1/a", "primary")  # a called paper is kept across searches

    def authors():
        cur.execute(f"SELECT authors, authors IS NULL FROM {R.CANDIDATES_TABLE} "
                    "WHERE dataset_id = '000001' AND doi = '10.1/a'")
        return cur.fetchone()

    assert authors() == (["X"], False)
    for missing in ({}, {"authors": None}, {"authors": []}):
        cand = {"doi": "10.1/a", "found_by": ["author_title_search"], "evidence": {}, "title": "A", **missing}
        _save(cur, "000001", _result(cands=[cand]), updated="2026-02-01")
        assert authors() == (["X"], False)
    # A paper that never had authors holds SQL NULL, not JSON null.
    cand = {"doi": "10.1/c", "found_by": ["llm_memory"], "evidence": {}}
    _save(cur, "000001", _result(cands=[cand]), updated="2026-03-01")
    cur.execute(f"SELECT authors IS NULL FROM {R.CANDIDATES_TABLE} WHERE dataset_id = '000001' AND doi = '10.1/c'")
    assert cur.fetchone() == (True,)
    # A search that does have authors still replaces them.
    cand = {"doi": "10.1/a", "found_by": ["author_title_search"], "evidence": {}, "authors": ["Y", "Z"]}
    _save(cur, "000001", _result(cands=[cand]), updated="2026-04-01")
    assert authors() == (["Y", "Z"], False)


def _call(cur, ds, doi, call, who="naterose"):
    cur.execute(f"UPDATE {R.CANDIDATES_TABLE} SET review_call = %s, reviewed_by = %s, reviewed_at = now() "
                "WHERE source = 'DANDI' AND dataset_id = %s AND doi = %s", (call, who, ds, doi))
    status = "confirmed" if call == "primary" else "rejected"
    cur.execute(f"UPDATE {R.REVIEWS_TABLE} SET status = %s, reviewed_by = %s, reviewed_at = now() "
                "WHERE source = 'DANDI' AND dataset_id = %s", (status, who, ds))


def test_reviewed_paper_calls_for_the_resolver(cur):
    _save(cur, "000001", _result())
    _call(cur, "000001", "10.1/a", "primary")
    _call(cur, "000001", "10.1/b", "not_primary")
    _save(cur, "000003", _result())
    _call(cur, "000003", "10.1/a", "unsure")
    calls = R.reviewed_paper_calls(cur, "DANDI", ["000001", "000003", "000099"])
    assert calls == {"000001": {"primary": {"10.1/a"}, "not_primary": {"10.1/b"}, "unsure": set()},
                     "000003": {"primary": set(), "not_primary": set(), "unsure": {"10.1/a"}}}
    assert R.reviewed_paper_calls(cur, "DANDI", []) == {}


def test_datasets_to_apply_and_mark_applied(cur):
    cur.execute("CREATE TABLE dandi_paper_map (id SERIAL, dandi_id TEXT, paper_doi TEXT)")
    _save(cur, "000001", _result())
    _call(cur, "000001", "10.1/a", "primary")
    _save(cur, "000003", _result())
    _call(cur, "000003", "10.1/a", "primary")
    cur.execute("INSERT INTO dandi_paper_map (dandi_id, paper_doi) VALUES ('000003', '10.1/A')")  # already mapped
    todo = R.datasets_to_apply(cur, "DANDI")
    assert todo == [{"dataset_id": "000001", "dois": ["10.1/a"], "reviewers": ["naterose"]}]
    assert R.mark_applied(cur, "DANDI", ["000001"], "run9") == 1
    assert R.datasets_to_apply(cur, "DANDI") == []  # applied; the paper never reached the map
    _call(cur, "000001", "10.1/a", "primary")  # confirmed again later: retried
    assert [r["dataset_id"] for r in R.datasets_to_apply(cur, "DANDI")] == ["000001"]


def test_a_call_made_during_an_apply_run_is_applied_by_the_next(cur):
    cur.execute("CREATE TABLE dandi_paper_map (id SERIAL, dandi_id TEXT, paper_doi TEXT)")
    _save(cur, "000001", _result())
    _call(cur, "000001", "10.1/a", "primary")
    cur.execute("SELECT clock_timestamp()")
    selected_at = cur.fetchone()[0]  # the apply run picks its datasets here
    cur.execute("INSERT INTO dandi_paper_map (dandi_id, paper_doi) VALUES ('000001', '10.1/a')")  # and maps 10.1/a
    _call(cur, "000001", "10.1/b", "primary")  # meanwhile the reviewer confirms a second paper
    assert R.mark_applied(cur, "DANDI", ["000001"], "run9", applied_at=selected_at.isoformat()) == 1
    assert R.datasets_to_apply(cur, "DANDI") == [
        {"dataset_id": "000001", "dois": ["10.1/b"], "reviewers": ["naterose"]}]


def test_unmapped_confirmations_are_left_for_the_next_run(cur):
    cur.execute("CREATE TABLE dandi_paper_map (id SERIAL, dandi_id TEXT, paper_doi TEXT)")
    for ds in ("000001", "000003"):
        _save(cur, ds, _result())
        _call(cur, ds, "10.1/a", "primary")
    cur.execute("INSERT INTO dandi_paper_map (dandi_id, paper_doi) VALUES ('000003', '10.1/A')")  # mapped
    # 000001's paper did not reach the map (say the archive's API failed): it is not stamped.
    assert R.unmapped_confirmations(cur, "DANDI", ["000001", "000003"]) == {"000001": ["10.1/a"]}
    assert R.unmapped_confirmations(cur, "DANDI", []) == {}
    assert R.mark_applied(cur, "DANDI", ["000003"], "run9") == 1
    assert [r["dataset_id"] for r in R.datasets_to_apply(cur, "DANDI")] == ["000001"]


def test_a_paper_the_resolver_refuses_is_not_retried(cur):
    from utils.paper_resolution import EXCLUDED_PRIMARY_PAPERS

    cur.execute("CREATE TABLE dandi_paper_map (id SERIAL, dandi_id TEXT, paper_doi TEXT)")
    ds, refused = next((d, sorted(p)[0]) for d, p in sorted(EXCLUDED_PRIMARY_PAPERS.items()))
    cur.execute("INSERT INTO dandi_dataset (dataset_id, title, dataset_status) VALUES (%s, 't', 'no_paper') "
                "ON CONFLICT (dataset_id) DO NOTHING", (ds,))
    cand = [{"doi": refused.upper(), "found_by": ["llm_memory"], "evidence": {"llm_memory": {}}, "is_llm_choice": True}]
    _save(cur, ds, _result(choice=refused, cands=cand))
    _call(cur, ds, refused.upper(), "primary")
    assert R.unmapped_confirmations(cur, "DANDI", [ds]) == {}


def test_apply_gives_up_after_max_attempts(cur):
    _save(cur, "000001", _result())
    _call(cur, "000001", "10.1/a", "primary")
    for _ in range(R.MAX_APPLY_ATTEMPTS - 1):
        assert R.count_apply_attempt(cur, "DANDI", ["000001"]) == []
    assert R.count_apply_attempt(cur, "DANDI", ["000001"]) == ["000001"]
    R.mark_applied(cur, "DANDI", ["000001"], "run9")
    assert R.datasets_to_apply(cur, "DANDI") == []
    cur.execute("SELECT apply_attempts FROM primary_paper_reviews WHERE dataset_id = '000001'")
    assert cur.fetchone() == (0,)  # a new call starts the count again
    assert R.count_apply_attempt(cur, "DANDI", []) == []


# ── Papers a review no longer confirms come off the site ──


def _site(cur, mapped):
    """The site's tables, with two citation links and one reuse label per mapped (dataset, DOI, doi_source)."""
    cur.execute(
        """
        ALTER TABLE dandi_dataset ADD COLUMN papers INT;
        CREATE TABLE dandi_paper_map (id SERIAL, dandi_id TEXT, paper_doi TEXT, doi_source TEXT);
        CREATE TABLE dandi_paper_citations (id SERIAL, dandi_id TEXT, primary_paper_doi TEXT, citing_paper_doi TEXT);
        CREATE TABLE dandi_paper_citation_classifications (id SERIAL, dandi_id TEXT, primary_paper_doi TEXT,
            citing_paper_doi TEXT, classification TEXT);
        """
    )
    for ds, doi, doi_source in mapped:
        cur.execute("INSERT INTO dandi_paper_map (dandi_id, paper_doi, doi_source) VALUES (%s, %s, %s)",
                    (ds, doi, doi_source))
        cur.execute("INSERT INTO dandi_paper_citations (dandi_id, primary_paper_doi, citing_paper_doi) "
                    "VALUES (%s, %s, '10.9/x'), (%s, %s, '10.9/y')", (ds, doi, ds, doi))
        cur.execute("INSERT INTO dandi_paper_citation_classifications (dandi_id, primary_paper_doi, citing_paper_doi, "
                    "classification) VALUES (%s, %s, '10.9/x', 'REUSE')", (ds, doi))
    cur.execute("UPDATE dandi_dataset d SET papers = (SELECT count(*) FROM dandi_paper_map m "
                "WHERE m.dandi_id = d.dataset_id), dataset_status = 'mapped' "
                "WHERE EXISTS (SELECT 1 FROM dandi_paper_map m WHERE m.dandi_id = d.dataset_id)")


def _on_site(cur, ds):
    out = []
    for table, col in (("dandi_paper_map", "paper_doi"), ("dandi_paper_citations", "primary_paper_doi"),
                       ("dandi_paper_citation_classifications", "primary_paper_doi")):
        cur.execute(f"SELECT lower({col}), count(*) FROM {table} WHERE dandi_id = %s GROUP BY 1 ORDER BY 1", (ds,))
        out.append(cur.fetchall())
    return out


def _dataset(cur, ds):
    cur.execute("SELECT papers, dataset_status FROM dandi_dataset WHERE dataset_id = %s", (ds,))
    return cur.fetchone()


def test_a_paper_called_not_primary_is_taken_off_the_site(cur):
    _save(cur, "000001", _result())
    _call(cur, "000001", "10.1/a", "primary")
    # 10.1/a is on the site because the reviewer confirmed it; 10.1/meta because DANDI's metadata names it.
    _site(cur, [("000001", "10.1/A", "primary_paper_review"), ("000001", "10.1/meta", "relatedResource")])
    assert R.papers_to_unmap(cur, "DANDI") == []  # still called primary

    _call(cur, "000001", "10.1/a", "not_primary", who="nate")
    todo = R.papers_to_unmap(cur, "DANDI")
    assert [(p["dataset_id"], p["doi"], p["doi_source"], p["review_call"], p["called_by"]) for p in todo] == [
        ("000001", "10.1/A", "primary_paper_review", "not_primary", "nate")]
    assert todo[0]["called_at"] is not None

    removed = R.unmap_papers(cur, "DANDI", todo, "run9")
    assert [(p["doi"], p["citations"], p["classifications"]) for p in removed] == [("10.1/A", 2, 1)]
    # The paper, its citation links and their label are gone; the metadata's paper is untouched.
    assert _on_site(cur, "000001") == [[("10.1/meta", 1)], [("10.1/meta", 2)], [("10.1/meta", 1)]]
    assert _dataset(cur, "000001") == (1, "mapped")
    cur.execute("SELECT dataset_id, doi, doi_source, review_call, called_by, called_at IS NOT NULL, citations, "
                "classifications, run_id, removed_at IS NOT NULL FROM primary_paper_removals")
    assert cur.fetchall() == [("000001", "10.1/A", "primary_paper_review", "not_primary", "nate", True, 2, 1,
                               "run9", True)]
    # The call stays, so the search never proposes the paper again, and nothing is left to do.
    assert "10.1/a" in R.rejected_dois(cur, "DANDI", "000001")
    assert R.papers_to_unmap(cur, "DANDI") == []
    assert R.unmap_papers(cur, "DANDI", [], "run9") == []


def test_a_dataset_left_without_a_paper_goes_back_to_unmapped(cur):
    for ds in ("000001", "000003"):
        _save(cur, ds, _result())
        _call(cur, ds, "10.1/a", "primary")
    _site(cur, [("000001", "10.1/a", "primary_paper_review"), ("000003", "10.1/a", "primary_paper_review")])
    _call(cur, "000001", "10.1/a", "unsure", who="nate")  # unsure: only a paper called primary is on the site
    cur.execute("UPDATE primary_paper_candidates SET review_call = NULL, reviewed_by = NULL, reviewed_at = NULL "
                "WHERE dataset_id = '000003' AND doi = '10.1/a'")  # the call was cleared
    todo = R.papers_to_unmap(cur, "DANDI")
    assert [(p["dataset_id"], p["review_call"], p["called_by"]) for p in todo] == [
        ("000001", "unsure", "nate"), ("000003", None, None)]
    R.unmap_papers(cur, "DANDI", todo, "run9")
    assert _on_site(cur, "000001") == [[], [], []] and _on_site(cur, "000003") == [[], [], []]
    # papers NULL, not 0: the next mapping run resolves the dataset again and settles it.
    assert _dataset(cur, "000001") == (None, "pending") and _dataset(cur, "000003") == (None, "pending")


def test_an_imported_paper_stays_until_a_reviewer_overrules_it(cur):
    """000020's paper comes from find_reuse's review file, which the resolver reads on every run."""
    R.seed_find_reuse_review(cur)
    doi = "10.1016/j.cell.2020.09.057"
    _site(cur, [("000020", "10.1016/J.CELL.2020.09.057", "find_reuse_review")])
    assert R.papers_to_unmap(cur, "DANDI") == []
    # Clearing the imported call does not take it off: the file still confirms it.
    cur.execute("UPDATE primary_paper_candidates SET review_call = NULL WHERE dataset_id = '000020'")
    assert R.papers_to_unmap(cur, "DANDI") == []
    _call(cur, "000020", doi, "not_primary", who="nate")
    todo = R.papers_to_unmap(cur, "DANDI")
    assert [(p["doi"], p["doi_source"], p["review_call"], p["called_by"]) for p in todo] == [
        ("10.1016/J.CELL.2020.09.057", "find_reuse_review", "not_primary", "nate")]
    R.unmap_papers(cur, "DANDI", todo, "run9")
    assert _on_site(cur, "000020") == [[], [], []]


def test_only_review_sourced_papers_of_reviewed_datasets_are_taken_off(cur):
    _save(cur, "000001", _result())
    _call(cur, "000001", "10.1/a", "not_primary")
    _save(cur, "000003", _result())
    _site(cur, [
        ("000001", "10.1/a", "relatedResource"),          # called not primary, but DANDI's metadata names it
        ("000002", "10.1/z", "primary_paper_review"),     # no review row for the dataset: not ours to judge
        ("000003", "10.1/gone", "primary_paper_review"),  # reviewed dataset, the paper's candidate row is gone
    ])
    assert [(p["dataset_id"], p["doi"], p["review_call"]) for p in R.papers_to_unmap(cur, "DANDI")] == [
        ("000003", "10.1/gone", None)]
    assert R.papers_to_unmap(cur, "OpenNeuro") == []


def test_review_helpers_without_tables(cur):
    cur.execute(f"DROP TABLE {R.CANDIDATES_TABLE}")
    assert R.reviewed_paper_calls(cur, "DANDI", ["000001"]) == {}
    assert R.datasets_to_apply(cur, "DANDI") == []
    assert R.unmapped_confirmations(cur, "DANDI", ["000001"]) == {}
    assert R.papers_to_unmap(cur, "DANDI") == []
