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
    assert calls == {"000001": {"primary": {"10.1/a"}, "not_primary": {"10.1/b"}}}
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


def test_review_helpers_without_tables(cur):
    cur.execute(f"DROP TABLE {R.CANDIDATES_TABLE}")
    assert R.reviewed_paper_calls(cur, "DANDI", ["000001"]) == {}
    assert R.datasets_to_apply(cur, "DANDI") == []
    assert R.unmapped_confirmations(cur, "DANDI", ["000001"]) == {}
