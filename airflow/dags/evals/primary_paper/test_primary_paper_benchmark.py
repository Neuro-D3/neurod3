"""
Tests for the primary-paper benchmark: the scoring rules, the answer key, the
runner (with the search faked: no network, no AI calls) and, against a
throwaway Postgres database, what a run stores and how it is scored again.

Run inside the Airflow container:
    python -m pytest /opt/airflow/dags/evals/primary_paper
"""

import os
import sys
import uuid
from contextlib import contextmanager

import pytest

# This folder is dags/evals/primary_paper, so dags/ is two levels up.
DAGS_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if DAGS_DIR not in sys.path:
    sys.path.insert(0, DAGS_DIR)

from evals import store  # noqa: E402
from evals.primary_paper import BENCHMARK, answer_key, runner, scoring as S  # noqa: E402

P, N, U = S.CALL_PRIMARY, S.CALL_NOT_PRIMARY, S.CALL_UNSURE
CONF, NONE = S.ROW_CONFIRMED, S.ROW_NONE_CONFIRMED


# --------------------------------------------------------------------------- #
# Scoring
# --------------------------------------------------------------------------- #

@pytest.mark.parametrize("calls, pick, expected", [
    ({"10.1/a": P}, "10.1/a", (CONF, S.RIGHT)),
    ({"10.1/A": P}, "10.1/a", (CONF, S.RIGHT)),                    # DOIs compare without case
    ({"10.1/a": P, "10.1/b": P}, "10.1/b", (CONF, S.RIGHT)),       # either of two primary papers
    ({"10.1/a": P, "10.1/b": N}, "10.1/b", (CONF, S.WRONG)),
    ({"10.1/a": P}, "10.1/other", (CONF, S.NEEDS_REVIEW)),         # maybe the published version: a person decides
    ({"10.1/a": P}, None, (CONF, S.MISSED)),
    ({"10.1/a": P}, "", (CONF, S.MISSED)),
    ({"10.1/a": N}, "10.1/a", (NONE, S.WRONG)),
    ({"10.1/a": N}, "10.1/new", (NONE, S.NEEDS_REVIEW)),
    ({"10.1/a": U}, "10.1/a", (NONE, S.NEEDS_REVIEW)),             # looked at, not decided
    ({"10.1/a": N}, None, (NONE, S.CORRECT_NONE)),
    ({"10.1/a": U}, None, (NONE, S.CORRECT_NONE)),
    ({}, None, (NONE, S.CORRECT_NONE)),
])
def test_score_pick(calls, pick, expected):
    assert S.score_pick(calls, pick) == expected


def test_a_failed_search_is_not_scored_whatever_it_returned():
    assert S.score_pick({"10.1/a": P}, None, failed=True) == (CONF, S.ERROR)
    assert S.score_pick({"10.1/a": N}, "10.1/a", failed=True) == (NONE, S.ERROR)


def _pairs(counts):
    return [pair for pair, n in counts.items() for _ in range(n)]


def test_metrics_read_the_matrix_the_usual_way():
    m = S.metrics(_pairs({
        (CONF, S.RIGHT): 72, (CONF, S.WRONG): 1, (CONF, S.NEEDS_REVIEW): 5, (CONF, S.MISSED): 8,
        (NONE, S.WRONG): 3, (NONE, S.NEEDS_REVIEW): 36, (NONE, S.CORRECT_NONE): 38,
    }))
    assert (m["tp"], m["fp"], m["fn"], m["tn"]) == (72, 4, 9, 38)   # a wrong pick on a confirmed dataset is FP and FN
    assert m["needs_review"] == 41 and m["picks"] == 117 and m["picks_judged"] == 76
    assert m["precision"] == round(72 / 76, 4)
    assert m["precision_min"] == round(72 / 117, 4)                 # every unjudged pick wrong
    assert m["precision_max"] == round(113 / 117, 4)                # every unjudged pick right
    assert m["recall"] == round(72 / 86, 4)
    assert m["recall_max"] == round(77 / 86, 4)                     # the 5 unjudged picks on confirmed datasets
    assert m["confirmed_datasets"] == 86 and m["none_confirmed_datasets"] == 77
    assert m["datasets"] == 163 and m["errors"] == 0
    p, r = 72 / 76, 72 / 86
    assert m["f1"] == round(2 * p * r / (p + r), 4)
    assert m["matrix"][NONE][S.NEEDS_REVIEW] == 36 and m["matrix"][CONF][S.CORRECT_NONE] == 0


def test_metrics_leave_failed_searches_out_and_survive_empty_runs():
    m = S.metrics(_pairs({(CONF, S.RIGHT): 1, (CONF, S.ERROR): 2, (NONE, S.ERROR): 1}))
    assert m["errors"] == 3 and m["scored"] == 1 and m["confirmed_datasets"] == 1
    assert m["precision"] == 1.0 and m["recall"] == 1.0
    empty = S.metrics([])
    assert empty["precision"] is None and empty["recall"] is None and empty["f1"] is None
    assert empty["precision_min"] is None and empty["datasets"] == 0
    none_judged = S.metrics(_pairs({(NONE, S.NEEDS_REVIEW): 2}))
    assert none_judged["precision"] is None
    assert (none_judged["precision_min"], none_judged["precision_max"]) == (0.0, 1.0)


def test_f1_is_zero_when_every_judged_pick_is_wrong():
    all_wrong = S.metrics(_pairs({(CONF, S.WRONG): 1}))
    assert (all_wrong["precision"], all_wrong["recall"], all_wrong["f1"]) == (0.0, 0.0, 0.0)
    assert "F1        0.0%" in S.format_report(all_wrong)
    # No pick judged, or no confirmed dataset: there is no F1 to give.
    assert S.metrics(_pairs({(CONF, S.MISSED): 1}))["f1"] is None
    assert S.metrics(_pairs({(NONE, S.WRONG): 1}))["f1"] is None


def test_report_text_names_every_score():
    text = S.format_report(S.metrics(_pairs({(CONF, S.RIGHT): 3, (NONE, S.NEEDS_REVIEW): 1, (NONE, S.CORRECT_NONE): 2})),
                           title="model x")
    assert "model x" in text and "Reviewers confirmed a paper (3)" in text and "Reviewers confirmed none (3)" in text
    assert "Precision 100.0% on the 3 judged picks of 4 (between 75.0% and 100.0%" in text
    assert "Recall    100.0%" in text and "needs review 1" in text


# --------------------------------------------------------------------------- #
# Answer key
# --------------------------------------------------------------------------- #

def test_review_file_is_the_manual_review():
    calls = answer_key.review_file_calls()
    by_call = [c for papers in calls.values() for c in papers.values()]
    assert len(calls) == 163
    assert (by_call.count(P), by_call.count(N), by_call.count(U)) == (89, 123, 9)
    assert all(doi == doi.lower() for papers in calls.values() for doi in papers)
    assert sum(1 for papers in calls.values() if P in papers.values()) == 86


def test_target_datasets_can_be_narrowed_but_only_to_reviewed_ones():
    everything = answer_key.target_datasets()
    assert len(everything) == 163 and everything == sorted(everything)
    assert answer_key.target_datasets(limit=5) == everything[:5]
    assert answer_key.target_datasets(dataset_ids=["000021", "000020"]) == ["000020", "000021"]
    with pytest.raises(ValueError, match="999999"):
        answer_key.target_datasets(dataset_ids=["000020", "999999"])
    assert answer_key.item_id("000020") == "DANDI:000020" and answer_key.dataset_of("DANDI:000020") == "000020"


def test_load_without_a_database_is_the_review_file():
    calls, about = answer_key.load(dataset_ids=["000020", "000028"])
    assert calls == {"000020": {"10.1016/j.cell.2020.09.057": P}, "000028": {"10.1152/jn.00105.2020": N}}
    assert about["by_call"] == {P: 1, N: 1} and about["added_or_changed_by"] == {}


# --------------------------------------------------------------------------- #
# Runner, with the search faked
# --------------------------------------------------------------------------- #

def _ctx(ds):
    return {"source": "DANDI", "dataset_id": ds, "title": f"Dataset {ds}", "description": "d",
            "contributors": [], "authors": [], "created": 2021}


def _result(choice=None, status=None, cands=None, **extra):
    cands = cands if cands is not None else ([{"doi": choice, "title": "T", "year": 2021, "found_by": ["names_dataset_id"],
                                               "llm_verdict": "primary", "is_llm_choice": True}] if choice else [])
    return {"status": status or ("proposed" if choice else "no_candidates"), "candidates": cands,
            "choice_doi": choice, "confidence": 9 if choice else None, "reasoning": "r", "cost_usd": 0.01,
            "memory": {"outcome": "not_found"}, "warnings": [], "error": None, "error_kind": None, "fatal": False,
            **extra}


@pytest.fixture
def fake_search(monkeypatch):
    """Replace the searches and the model; ``answers[(model, dataset)]`` is the model's result."""
    seen = {"searches": [], "proposals": []}
    answers = {}

    def search(session, ctx, telemetry):
        seen["searches"].append(ctx["dataset_id"])
        return [[{"doi": "10.1/found", "found_by": ["names_dataset_id"], "evidence": {}}], []]

    def propose(session, ctx, **kwargs):
        seen["proposals"].append((kwargs["model"], ctx["dataset_id"], kwargs))
        answer = answers.get((kwargs["model"], ctx["dataset_id"]), _result())
        if isinstance(answer, Exception):
            raise answer
        return answer

    monkeypatch.setattr(runner, "search_candidates", search)
    monkeypatch.setattr(runner, "propose_for_dataset", propose)
    return seen, answers


CALLS = {"000001": {"10.1/right": P}, "000002": {"10.1/bad": N}, "000003": {"10.1/right3": P}}


def _run(models, **kwargs):
    return runner.run(models, contexts=[_ctx(d) for d in CALLS], calls=CALLS, write=False, workers=2,
                      log=lambda s: None, **kwargs)


def test_every_model_chooses_among_the_same_search_results(fake_search):
    seen, answers = fake_search
    answers[("v/a", "000001")] = _result("10.1/right")
    answers[("v/b", "000001")] = _result("10.1/else")
    report = _run(["v/a", "v/b", "v/a"])                       # a repeated model runs once
    assert sorted(seen["searches"]) == ["000001", "000002", "000003"]      # once per dataset, not per model
    assert len(seen["proposals"]) == 6
    by_dataset = {}
    for model, ds, kwargs in seen["proposals"]:
        assert kwargs["search_groups"] is not None
        assert "exclude_dois" not in kwargs                    # blind: the reviewers' calls are never passed in
        by_dataset.setdefault(ds, []).append(kwargs["work_cache"])
    assert all(a is b for a, b in by_dataset.values())         # one lookup cache per dataset, shared by the models
    assert len({id(v[0]) for v in by_dataset.values()}) == 3   # and not shared between datasets
    runs = {r["model"]: r for r in report["runs"]}
    assert list(runs) == ["v/a", "v/b"]
    assert runs["v/a"]["metrics"]["tp"] == 1 and runs["v/b"]["metrics"]["needs_review"] == 1
    assert runs["v/a"]["cost_usd"] == 0.03 and runs["v/a"]["status"] == store.STATUS_FINISHED
    outcomes = {r["item_id"]: r["outcome"] for r in runs["v/a"]["results"]}
    assert outcomes == {"DANDI:000001": S.RIGHT, "DANDI:000002": S.CORRECT_NONE, "DANDI:000003": S.MISSED}


def test_a_model_that_cannot_go_on_is_not_asked_again_and_the_others_finish(fake_search):
    seen, answers = fake_search
    for ds in CALLS:
        answers[("v/broke", ds)] = _result(status="error", error="HTTP 402: out of credit", error_kind="no_credit",
                                           fatal=True)
    answers[("v/ok", "000001")] = _result("10.1/right")
    report = runner.run(["v/broke", "v/ok"], contexts=[_ctx(d) for d in CALLS], calls=CALLS, write=False, workers=1,
                        log=lambda s: None)
    runs = {r["model"]: r for r in report["runs"]}
    assert runs["v/broke"]["status"] == store.STATUS_FAILED and "out of credit" in runs["v/broke"]["error"]
    assert runs["v/broke"]["metrics"]["errors"] == 3 and runs["v/broke"]["metrics"]["precision"] is None
    assert [m for m, _ds, _k in seen["proposals"]].count("v/broke") == 1          # asked once, then left alone
    assert runs["v/ok"]["status"] == store.STATUS_FINISHED and runs["v/ok"]["metrics"]["tp"] == 1


def test_a_search_with_no_answer_is_an_error_for_every_model(fake_search, monkeypatch):
    seen, _answers = fake_search

    def search(session, ctx, telemetry):
        if ctx["dataset_id"] == "000002":
            raise runner.requests.ConnectionError("Europe PMC did not answer")
        return [[], []]

    monkeypatch.setattr(runner, "search_candidates", search)
    report = _run(["v/a", "v/b"])
    for r in report["runs"]:
        failed = [x for x in r["results"] if x["outcome"] == S.ERROR]
        assert [x["item_id"] for x in failed] == ["DANDI:000002"] and "did not answer" in failed[0]["error"]
        assert r["metrics"]["errors"] == 1 and r["status"] == store.STATUS_FINISHED
    assert all(ds != "000002" for _m, ds, _k in seen["proposals"])


def _quota_spent():
    return runner.ApiQuotaExhausted("https://api.openalex.org/works", 3600, 429)


def test_a_spent_lookup_quota_stops_the_run_for_every_model(fake_search, monkeypatch):
    seen, answers = fake_search
    answers[("v/a", "000001")] = _result("10.1/right")
    searched = []

    def search(session, ctx, telemetry):
        searched.append(ctx["dataset_id"])
        if len(searched) >= 2:
            raise _quota_spent()
        return [[], []]

    monkeypatch.setattr(runner, "search_candidates", search)
    report = runner.run(["v/a", "v/b"], contexts=[_ctx(d) for d in CALLS], calls=CALLS, write=False, workers=1,
                        log=lambda s: None)
    assert len(searched) == 2                                   # the third dataset is not searched at all
    assert {ds for _m, ds, _k in seen["proposals"]} == {searched[0]}
    for r in report["runs"]:
        assert r["status"] == store.STATUS_FAILED and "quota" in r["error"].lower()
        assert r["metrics"]["errors"] == 2
        kinds = sorted(x["detail"]["error_kind"] for x in r["results"] if x["outcome"] == S.ERROR)
        assert kinds == ["model_stopped", "quota_exhausted"]


def test_a_quota_spent_inside_one_models_lookups_stops_the_others_too(fake_search):
    seen, answers = fake_search
    for ds in CALLS:
        answers[("v/a", ds)] = _result(status="error", error="OpenAlex: come back tomorrow",
                                       error_kind="quota_exhausted", fatal=True)
    report = runner.run(["v/a", "v/b"], contexts=[_ctx(d) for d in CALLS], calls=CALLS, write=False, workers=1,
                        log=lambda s: None)
    assert len(seen["searches"]) == 1 and len(seen["proposals"]) == 1     # v/b is not asked, nothing else searched
    assert all(r["status"] == store.STATUS_FAILED and "quota" in r["error"].lower() for r in report["runs"])


def test_an_exception_in_one_dataset_does_not_lose_the_run(fake_search):
    _seen, answers = fake_search
    answers[("v/a", "000002")] = RuntimeError("boom")
    answers[("v/a", "000003")] = _result("10.1/right3")
    r = _run(["v/a"])["runs"][0]
    assert r["metrics"]["errors"] == 1 and r["metrics"]["tp"] == 1 and r["status"] == store.STATUS_FINISHED


def test_score_results_says_where_a_confirmed_paper_was_lost():
    def row(ds, answer, cands, status="proposed"):
        return {"item_id": f"DANDI:{ds}", "answer": answer,
                "detail": {"status": status, "candidates": [
                    {"doi": d, "found_by": ["author_title_search"], "is_llm_choice": d == answer} for d in cands]}}

    scored, m = runner.score_results([
        row("000001", "10.1/x", ["10.1/x", "10.1/RIGHT"]),           # found the reviewers' paper, picked another
        row("000003", None, ["10.1/y"], status="none_chosen"),       # never found it
        row("000002", "10.1/bad", ["10.1/bad"]),
    ], CALLS)
    assert scored["DANDI:000001"]["outcome"] == S.NEEDS_REVIEW
    assert scored["DANDI:000001"]["detail"]["lost_at"] == runner.STAGE_CHOICE
    assert scored["DANDI:000001"]["detail"]["reviewer_primary_found"] == ["10.1/right"]
    assert scored["DANDI:000003"]["detail"]["lost_at"] == runner.STAGE_SEARCH
    assert scored["DANDI:000002"]["detail"]["lost_at"] is None and scored["DANDI:000002"]["detail"]["row"] == NONE
    assert m["diagnostics"]["confirmed_paper_lost_at"] == {runner.STAGE_CHOICE: 1, runner.STAGE_SEARCH: 1}
    assert m["diagnostics"]["pick_found_by"] == {S.NEEDS_REVIEW: {"author_title_search": 1},
                                                 S.WRONG: {"author_title_search": 1}}
    assert m["diagnostics"]["by_search_status"] == {"proposed": 2, "none_chosen": 1}


def test_models_must_be_openrouter_slugs():
    assert runner.clean_models([" v/a ", "v/b", "v/a", ""]) == ["v/a", "v/b"]
    with pytest.raises(ValueError, match="No model"):
        runner.clean_models(["", " "])
    with pytest.raises(ValueError, match="deepseek-chat"):
        runner.clean_models(["v/a", "deepseek-chat"])


def test_comparison_lists_each_model_once():
    report = {"model": "v/a", "cost_usd": 0.4, "status": store.STATUS_FINISHED,
              "metrics": S.metrics(_pairs({(CONF, S.RIGHT): 3, (NONE, S.WRONG): 1}))}
    text = runner.format_comparison([report, {**report, "model": "v/b", "status": store.STATUS_FAILED}])
    assert text.count("75.0%") >= 2 and "v/a" in text and "(did not finish)" in text.splitlines()[2]


# --------------------------------------------------------------------------- #
# Against a real Postgres (a throwaway database, never dag_data)
# --------------------------------------------------------------------------- #

@pytest.fixture
def db(monkeypatch):
    psycopg2 = pytest.importorskip("psycopg2")
    from utils.environment import get_database_config
    cfg = get_database_config()

    def connect(dbname):
        return psycopg2.connect(host=cfg["host"], port=cfg["port"], user=cfg["user"], password=cfg["password"],
                                dbname=dbname, connect_timeout=3)

    try:
        admin = connect(cfg["database"])
    except Exception as e:  # no Postgres here
        pytest.skip(f"no Postgres: {e}")
    admin.autocommit = True
    name = f"eval_test_{uuid.uuid4().hex[:8]}"
    admin.cursor().execute(f"CREATE DATABASE {name};")
    conn = connect(name)
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE dandi_dataset (id SERIAL PRIMARY KEY, dataset_id VARCHAR(255) UNIQUE, title TEXT,
            description TEXT, full_description TEXT, contributors JSONB, created_at TIMESTAMP);
        INSERT INTO dandi_dataset (dataset_id, title, description, created_at) VALUES
            ('000020', 'Patch-seq', 'd', '2020-01-01'), ('000028', 'Rejected pick', 'd', '2020-01-01'),
            ('000050', 'Another', 'd', '2020-01-01');
        """
    )

    @contextmanager
    def get_conn():
        c = connect(name)
        try:
            yield c
            c.commit()
        finally:
            c.close()

    monkeypatch.setattr(runner, "get_db_connection", get_conn)
    try:
        yield cur
    finally:
        conn.close()
        admin.cursor().execute(f"DROP DATABASE {name};")
        admin.close()


IDS = ["000020", "000028", "000050"]
# In the review file: 000020 has 10.1016/j.cell.2020.09.057 primary; 000028 and 000050 each have one not_primary paper.


def _stored(cur, run_id):
    return {r["item_id"]: r for r in store.results(cur, run_id)}


def test_a_run_is_stored_scored_and_can_be_scored_again(db, fake_search):
    _seen, answers = fake_search
    answers[("v/a", "000020")] = _result("10.1016/J.CELL.2020.09.057")
    answers[("v/a", "000028")] = _result("10.9/new-paper")
    answers[("v/a", "000050")] = _result("10.1038/s41593-019-0550-9")        # the paper the review file rejects
    report = runner.run(["v/a"], dataset_ids=IDS, workers=2, run_group="g1", started_by="test", log=lambda s: None)
    run_id = report["runs"][0]["run_id"]

    (stored_run,) = store.runs(db, BENCHMARK)
    assert stored_run["id"] == run_id and stored_run["status"] == store.STATUS_FINISHED
    assert stored_run["run_group"] == "g1" and stored_run["model"] == "v/a" and stored_run["items"] == 3
    assert float(stored_run["cost_usd"]) == 0.03 and stored_run["finished_at"] is not None
    assert stored_run["params"]["answer_key"]["datasets"] == 3
    m = stored_run["metrics"]
    assert (m["tp"], m["fp"], m["needs_review"]) == (1, 1, 1)
    assert m["precision"] == 0.5 and (m["precision_min"], m["precision_max"]) == (0.3333, 0.6667)
    rows = _stored(db, run_id)
    assert {k: v["outcome"] for k, v in rows.items()} == {
        "DANDI:000020": S.RIGHT, "DANDI:000028": S.NEEDS_REVIEW, "DANDI:000050": S.WRONG}
    detail = rows["DANDI:000028"]["detail"]
    assert detail["title"] == "Rejected pick" and detail["pick"]["doi"] == "10.9/new-paper"
    assert detail["row"] == NONE and detail["reviewer_calls"] == {"10.1152/jn.00105.2020": N}

    # A person judges the unjudged pick: every stored run is scored by it, with no new search.
    store.save_judgment(db, BENCHMARK, "DANDI:000028", "10.9/new-paper", P, "NathanielRose", note="it is the paper")
    (again,) = runner.rescore(log=lambda s: None)
    assert again["run_id"] == run_id and again["metrics"]["tp"] == 2 and again["metrics"]["needs_review"] == 0
    assert again["metrics"]["precision"] == 0.6667
    rows = _stored(db, run_id)
    assert rows["DANDI:000028"]["outcome"] == S.RIGHT and rows["DANDI:000028"]["detail"]["row"] == CONF
    assert rows["DANDI:000028"]["detail"]["pick"]["doi"] == "10.9/new-paper"       # the answer is untouched
    assert store.runs(db, BENCHMARK)[0]["metrics"]["tp"] == 2

    # A later call on the same pick replaces the first.
    store.save_judgment(db, BENCHMARK, "DANDI:000028", "10.9/new-paper", N, "bendichter")
    (again,) = runner.rescore(log=lambda s: None)
    assert (again["metrics"]["tp"], again["metrics"]["fp"]) == (1, 2)
    assert len(store.judgments(db, BENCHMARK)) == 1


def test_calls_made_in_the_review_tab_count_and_nothing_is_written_there(db, fake_search):
    from utils import primary_paper_reviews as R
    R.ensure_review_tables(db)
    db.execute(
        f"""
        INSERT INTO {R.CANDIDATES_TABLE} (source, dataset_id, doi, review_call, reviewed_by, reviewed_at) VALUES
            ('DANDI', '000028', '10.9/New-Paper', 'primary', 'yarikoptic', now()),
            ('DANDI', '000028', '10.9/uncalled', NULL, NULL, NULL),
            ('OpenNeuro', '000028', '10.9/other-archive', 'primary', 'rly', now())
        """
    )
    _seen, answers = fake_search
    answers[("v/a", "000028")] = _result("10.9/new-paper")

    with_tab = runner.run(["v/a"], dataset_ids=["000028"], run_group="tab", log=lambda s: None)
    assert with_tab["runs"][0]["metrics"]["tp"] == 1
    assert with_tab["answer_key"]["added_or_changed_by"] == {answer_key.ORIGIN_REVIEW_TAB: 1}

    without = runner.run(["v/a"], dataset_ids=["000028"], run_group="file", use_review_tab=False, log=lambda s: None)
    assert without["runs"][0]["metrics"]["needs_review"] == 1

    # Scoring again keeps each run's own setting.
    by_group = {r["run_group"]: r["id"] for r in store.runs(db, BENCHMARK)}
    rescored = {r["run_id"]: r["metrics"] for r in runner.rescore(log=lambda s: None)}
    assert rescored[by_group["tab"]]["tp"] == 1 and rescored[by_group["file"]]["needs_review"] == 1

    db.execute(f"SELECT count(*), count(review_call) FROM {R.CANDIDATES_TABLE}")
    assert db.fetchone() == (3, 2)                                   # the review tab's table is only read
    db.execute(f"SELECT count(*) FROM {R.REVIEWS_TABLE}")
    assert db.fetchone()[0] == 0


def test_a_call_cleared_in_the_review_tab_is_nobodys_call(db, fake_search):
    from utils import primary_paper_reviews as R
    from utils.primary_paper_search import FOUND_BY_AUTHOR_TITLE, FOUND_BY_FIND_REUSE_REVIEW
    R.ensure_review_tables(db)
    rejected_50, rejected_28 = "10.1038/s41593-019-0550-9", "10.1152/jn.00105.2020"     # not_primary in the review file
    db.execute(
        f"""
        INSERT INTO {R.CANDIDATES_TABLE} (source, dataset_id, doi, found_by, review_call) VALUES
            ('DANDI', '000050', %s, %s, NULL),
            ('DANDI', '000028', %s, %s, NULL)
        """,
        # 000050: imported from the review, then cleared by a reviewer.
        # 000028: only ever found by the search, in a database the review was not imported into.
        (rejected_50.upper(), [FOUND_BY_AUTHOR_TITLE, FOUND_BY_FIND_REUSE_REVIEW], rejected_28, [FOUND_BY_AUTHOR_TITLE]),
    )
    calls, about = answer_key.load(db, dataset_ids=IDS)
    assert rejected_50 not in calls["000050"] and calls["000028"][rejected_28] == N
    assert about["added_or_changed_by"] == {answer_key.ORIGIN_REVIEW_TAB: 1}
    file_only, _about = answer_key.load(db, dataset_ids=IDS, use_review_tab=False)
    assert file_only["000050"][rejected_50] == N

    _seen, answers = fake_search
    answers[("v/a", "000050")] = _result(rejected_50)
    answers[("v/a", "000028")] = _result(rejected_28)
    m = runner.run(["v/a"], dataset_ids=IDS, run_group="cleared", log=lambda s: None)["runs"][0]["metrics"]
    assert (m["fp"], m["needs_review"]) == (1, 1)               # the cleared pick waits for a call; the other is wrong

    # Called again in the tab, and every stored run follows.
    db.execute(f"UPDATE {R.CANDIDATES_TABLE} SET review_call = 'primary' WHERE dataset_id = '000050'")
    (again,) = runner.rescore(log=lambda s: None)
    assert (again["metrics"]["tp"], again["metrics"]["fp"], again["metrics"]["needs_review"]) == (1, 1, 0)


def test_no_write_stores_nothing(db, fake_search):
    report = runner.run(["v/a"], dataset_ids=IDS, write=False, log=lambda s: None)
    assert report["runs"][0]["run_id"] is None and len(report["runs"][0]["results"]) == 3
    db.execute("SELECT to_regclass('public.eval_runs')")
    assert db.fetchone()[0] is None


def test_a_dataset_missing_from_the_database_is_reported_not_scored(db, fake_search):
    report = runner.run(["v/a"], dataset_ids=IDS + ["000056"], log=lambda s: None)
    assert report["missing_datasets"] == ["000056"] and report["runs"][0]["metrics"]["datasets"] == 3


def test_tables_can_be_created_twice(db):
    store.ensure_tables(db)
    store.ensure_tables(db)
    assert store.runs(db, BENCHMARK) == [] and store.judgments(db, BENCHMARK) == []


# --------------------------------------------------------------------------- #
# The DAG
# --------------------------------------------------------------------------- #

def test_dag_is_manual_and_checks_its_settings():
    pytest.importorskip("airflow")
    from airflow.exceptions import AirflowFailException

    from evals.primary_paper import primary_paper_benchmark_dag as D

    assert D.dag.dag_id == "primary_paper_benchmark"
    assert [t.task_id for t in D.dag.topological_sort()] == ["prepare", "run_benchmark"]
    assert D.dag.get_task("run_benchmark").pool == "paper_reuse_classification_pool"
    assert type(D.dag.timetable).__name__ == "NullTimetable"       # started by hand only: every run costs money
    assert D.models_from({}) == [D.DEFAULT_MODEL]
    assert D.models_from({"models": "v/a, v/b"}) == ["v/a", "v/b"]
    with pytest.raises(AirflowFailException, match="slugs"):
        D.models_from({"models": ["not-a-slug"]})
    assert D.reasoning_effort_from({"reasoning_effort": "none"}) is None
    with pytest.raises(AirflowFailException):
        D.reasoning_effort_from({"reasoning_effort": "extreme"})
    assert D.dataset_ids_from({"dataset_ids": []}) is None
    assert D.dataset_ids_from({"dataset_ids": "000020 000021"}) == ["000020", "000021"]
