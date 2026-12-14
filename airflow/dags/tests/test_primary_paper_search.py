"""utils.primary_paper_search: candidate handling, the memory check, and the model's choice (no network)."""

import pytest

from utils import primary_paper_search as P
from utils.find_reuse_core import Telemetry

CTX = {
    "source": "DANDI", "dataset_id": "000060",
    "title": 'Dataset for Finkelstein, Fontolan et al. "Attractor dynamics gate cortical information flow during decision-making"',
    "description": "Silicon probe recordings", "contributors": ["Finkelstein, Arseny", "Svoboda, Karel"],
    "authors": ["Finkelstein, Arseny", "Svoboda, Karel"], "created": 2021,
}


def test_surname_handles_both_orders_and_organisations():
    assert P.surname("Siegle, Josh") == "Siegle"
    assert P.surname("Josh Siegle") == "Siegle"
    assert P.surname("International Brain Laboratory") is None
    assert P.surname("") is None


def test_search_title_prefers_a_quoted_paper_title():
    assert P.search_title(CTX["title"]) == "Attractor dynamics gate cortical information flow during decision-making"
    assert P.search_title("Dataset for Smith et al. 2021: Grid cells in the dark entorhinal cortex") == \
        "Grid cells in the dark entorhinal cortex"
    assert P.search_title("Patch-seq recordings from mouse visual cortex") == "Patch-seq recordings from mouse visual cortex"


def test_author_names_puts_authors_and_contacts_first():
    contributors = [
        {"name": "Wakeman, Wayne", "roles": ["dcite:DataManager"]},
        {"name": "Siegle, Josh", "roles": ["dcite:Author", "dcite:ContactPerson"]},
        {"name": "Allen Institute", "roles": ["dcite:Sponsor"]},
    ]
    assert P.author_names(contributors) == ["Siegle, Josh", "Wakeman, Wayne", "Allen Institute"]
    assert P.contributor_names(["A B", "A B", "C D"]) == ["A B", "C D"]


def test_merge_candidates_keeps_every_linkage_and_evidence():
    a = P._candidate("10.1/X", P.FOUND_BY_ID_MENTION, {"query": "q"}, title=None, year=2020)
    b = P._candidate("10.1/x", P.FOUND_BY_LLM_MEMORY, {"check": "ok"}, title="Real title")
    [m] = P.merge_candidates([[a], [b]])
    assert m["found_by"] == [P.FOUND_BY_ID_MENTION, P.FOUND_BY_LLM_MEMORY]
    assert set(m["evidence"]) == {P.FOUND_BY_ID_MENTION, P.FOUND_BY_LLM_MEMORY}
    assert m["title"] == "Real title" and m["year"] == 2020


def test_title_overlap():
    assert P.title_overlap("Attractor dynamics gate cortical information flow",
                           "Attractor dynamics gate cortical information flow during decision-making") == 1.0
    assert P.title_overlap("A survey of spiking in mouse visual cortex", "Organs from the lab") == 0.0
    assert P.title_overlap("", "x") == 0.0


def test_abstract_from_inverted_index():
    assert P.abstract_from_inverted_index({"world": [1], "hello": [0], "again": [2]}) == "hello world again"
    assert P.abstract_from_inverted_index(None) is None


def test_parse_choice_validates_everything():
    out = P.parse_choice({"choice": 2, "confidence": 14, "reasoning": "r",
                          "candidates": [{"n": 1, "verdict": "related", "note": "x"},
                                         {"n": 2, "verdict": "PRIMARY"}, {"n": 9, "verdict": "primary"}]}, 2)
    assert out["choice"] == 2 and out["confidence"] == 10
    assert out["verdicts"] == {1: {"verdict": "related", "note": "x"}, 2: {"verdict": "primary", "note": None}}

    bad = P.parse_choice({"choice": 7, "confidence": "high"}, 3)
    assert bad["choice"] == 0 and bad["confidence"] is None and len(bad["warnings"]) == 2
    assert P.parse_choice(None, 3)["choice"] == 0


def test_choice_prompt_lists_linkage_and_metadata():
    cands = [{"doi": "10.1/a", "found_by": [P.FOUND_BY_ID_MENTION, P.FOUND_BY_AUTHOR_TITLE], "title": "T",
              "authors": ["A One"], "year": 2021, "venue": "Nature", "type": "article", "abstract": "abs"}]
    prompt = P.build_choice_prompt(CTX, cands)
    assert "[1] DOI: 10.1/a" in prompt and "Names the dataset ID" in prompt and "Author + title search" in prompt
    assert "Dataset ID: 000060" in prompt


# --------------------------------------------------------------------------- #
# The from-memory pick is kept only when its DOI checks out
# --------------------------------------------------------------------------- #

def _llm(data=None, error=None, fatal=False, cost=0.001):
    return lambda *a, **k: {"data": data, "usage": {"cost": cost}, "error": error,
                            "error_kind": "http_error" if error else None, "fatal": fatal}


def test_memory_pick_kept_when_doi_resolves_to_its_title(monkeypatch):
    monkeypatch.setattr(P, "call_llm_json", _llm({"found": True, "doi": "10.1038/s41593-021-00840-6",
                                                  "title": "Attractor dynamics gate cortical information flow"}))
    monkeypatch.setattr(P, "fetch_work", lambda s, doi, telemetry: {
        "title": "Attractor dynamics gate cortical information flow during decision-making", "year": 2021})
    cands, rec = P.llm_memory_candidate(None, CTX, telemetry=Telemetry(), model="x/y", reasoning_effort=None)
    assert rec["outcome"] == "doi_checked" and cands[0]["doi"] == "10.1038/s41593-021-00840-6"


def test_memory_pick_with_wrong_doi_falls_back_to_its_title(monkeypatch):
    monkeypatch.setattr(P, "call_llm_json", _llm({"found": True, "doi": "10.1038/wrong",
                                                  "title": "Attractor dynamics gate cortical information flow"}))
    monkeypatch.setattr(P, "fetch_work", lambda s, doi, telemetry: {"title": "Some other paper entirely"})
    monkeypatch.setattr(P, "search_work_by_title", lambda s, t, telemetry: {"doi": "10.1038/right", "title": t})
    cands, rec = P.llm_memory_candidate(None, CTX, telemetry=Telemetry(), model="x/y", reasoning_effort=None)
    assert rec["outcome"] == "title_recovered" and cands[0]["doi"] == "10.1038/right"
    assert cands[0]["evidence"][P.FOUND_BY_LLM_MEMORY]["doi_resolves_to"] == "Some other paper entirely"


def test_memory_pick_dropped_when_nothing_checks_out(monkeypatch):
    monkeypatch.setattr(P, "call_llm_json", _llm({"found": True, "doi": "10.1038/wrong", "title": "Made up"}))
    monkeypatch.setattr(P, "fetch_work", lambda s, doi, telemetry: None)
    monkeypatch.setattr(P, "search_work_by_title", lambda s, t, telemetry: None)
    cands, rec = P.llm_memory_candidate(None, CTX, telemetry=Telemetry(), model="x/y", reasoning_effort=None)
    assert cands == [] and rec["outcome"] == "unverified"


# --------------------------------------------------------------------------- #
# propose_for_dataset end to end, with the searches and the model faked
# --------------------------------------------------------------------------- #

@pytest.fixture
def searches(monkeypatch):
    monkeypatch.setattr(P, "find_id_mentions", lambda s, src, ds, telemetry: [
        P._candidate("10.1/reuse", P.FOUND_BY_ID_MENTION, {"query": "q"}),
        P._candidate("10.1/rejected", P.FOUND_BY_ID_MENTION, {"query": "q"})])
    monkeypatch.setattr(P, "find_author_title_matches", lambda *a, **k: [
        P._candidate("10.1/primary", P.FOUND_BY_AUTHOR_TITLE, {"author": "Finkelstein"}),
        P._candidate("10.1/correction", P.FOUND_BY_AUTHOR_TITLE, {"author": "Finkelstein"})])
    monkeypatch.setattr(P, "llm_memory_candidate", lambda *a, **k: (
        [P._candidate("10.1/primary", P.FOUND_BY_LLM_MEMORY, {"check": "ok"})], {"outcome": "doi_checked",
                                                                                 "usage": {"cost": 0.001}}))
    titles = {"10.1/reuse": "A reanalysis", "10.1/primary": "Attractor dynamics",
              "10.1/correction": "Publisher Correction: Attractor dynamics", "10.1/rejected": "Rejected"}
    monkeypatch.setattr(P, "fetch_work", lambda s, doi, telemetry: {"title": titles[doi], "year": 2021,
                                                                    "authors": ["A"], "abstract": "x"})


def test_propose_chooses_among_checked_candidates(monkeypatch, searches):
    seen = {}

    def fake_llm(prompt, **k):
        seen["prompt"] = prompt
        return {"data": {"choice": 2, "confidence": 9, "reasoning": "same authors and title",
                         "candidates": [{"n": 1, "verdict": "related"}, {"n": 2, "verdict": "primary"}]},
                "usage": {"cost": 0.002}, "error": None, "error_kind": None, "fatal": False}

    monkeypatch.setattr(P, "call_llm_json", fake_llm)
    r = P.propose_for_dataset(None, CTX, telemetry=Telemetry(), exclude_dois=["10.1/REJECTED"])
    dois = [c["doi"] for c in r["candidates"]]
    assert dois == ["10.1/reuse", "10.1/primary"]  # rejected and the correction notice are gone
    assert r["status"] == "proposed" and r["choice_doi"] == "10.1/primary" and r["confidence"] == 9
    primary = r["candidates"][1]
    assert primary["found_by"] == [P.FOUND_BY_AUTHOR_TITLE, P.FOUND_BY_LLM_MEMORY]
    assert primary["is_llm_choice"] and primary["llm_verdict"] == "primary"
    assert r["cost_usd"] == pytest.approx(0.003)
    assert "10.1/rejected" not in seen["prompt"]


def test_propose_none_chosen(monkeypatch, searches):
    monkeypatch.setattr(P, "call_llm_json", _llm({"choice": 0, "confidence": 8, "reasoning": "none fits"}))
    r = P.propose_for_dataset(None, CTX, telemetry=Telemetry())
    assert r["status"] == "none_chosen" and r["choice_doi"] is None
    assert not any(c["is_llm_choice"] for c in r["candidates"])


def test_propose_no_candidates_skips_the_choice(monkeypatch):
    monkeypatch.setattr(P, "find_id_mentions", lambda *a, **k: [])
    monkeypatch.setattr(P, "find_author_title_matches", lambda *a, **k: [])
    monkeypatch.setattr(P, "llm_memory_candidate", lambda *a, **k: ([], {"outcome": "not_found"}))
    monkeypatch.setattr(P, "call_llm_json", lambda *a, **k: pytest.fail("no choice call without candidates"))
    assert P.propose_for_dataset(None, CTX, telemetry=Telemetry())["status"] == "no_candidates"


def test_propose_stops_on_a_fatal_memory_error(monkeypatch, searches):
    monkeypatch.setattr(P, "llm_memory_candidate", lambda *a, **k: (
        [], {"outcome": "error", "error": "HTTP 402", "error_kind": "http_error", "fatal": True}))
    r = P.propose_for_dataset(None, CTX, telemetry=Telemetry())
    assert r["status"] == "error" and r["fatal"]


def test_propose_reports_a_choice_error(monkeypatch, searches):
    monkeypatch.setattr(P, "call_llm_json", _llm(error="HTTP 500 after 3 attempts"))
    r = P.propose_for_dataset(None, CTX, telemetry=Telemetry())
    assert r["status"] == "error" and not r["fatal"]
    assert [c["doi"] for c in r["candidates"]] == ["10.1/reuse", "10.1/rejected", "10.1/primary"]
