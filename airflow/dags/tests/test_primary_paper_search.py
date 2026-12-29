"""utils.primary_paper_search: candidate handling, the memory check, and the model's choice (no network)."""

import pytest
import requests

from utils import primary_paper_search as P
from utils.find_reuse_core import ApiQuotaExhausted, HttpFetchFailed, Telemetry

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


# --------------------------------------------------------------------------- #
# B5: only notices are dropped by title, never a paper that starts with the same word
# --------------------------------------------------------------------------- #

REAL_PAPERS = [
    "Decision-making neurons in mouse frontal cortex",
    "Decision making under uncertainty in the rat orbitofrontal cortex",
    "Decisions, decisions: a model of choice in parietal cortex",
    "Correction of motion artifacts in two-photon imaging",
    "Corrections for multiple comparisons in fMRI",
    "Correction to the spike count variance estimate under refractoriness",
    "Correction for multiple comparisons in fMRI",
    "Correction for motion and physiological noise et cetera in awake imaging",
    "Retraction of neurites during cortical development",
    "Retraction bulbs mark degenerating axons after injury",
    "Review of neural population dynamics in motor cortex",
    "Reviewer agreement in grant peer review",
    "Recommendation of standard formats for neurophysiology data",
    "Recommendations for sharing electrophysiology data",
    "Author-level metrics and data sharing in neuroscience",
    "Publisher policies on data availability",
    "Erratic firing of dopamine neurons",
    "A survey of spiking in the mouse visual system",
    "",
]

NOTICES = [
    "Publisher Correction: Attractor dynamics gate cortical information flow",
    "Author Correction: Attractor dynamics gate cortical information flow",
    "author correction to: attractor dynamics",
    "Correction: Attractor dynamics gate cortical information flow",
    "Correction to: Attractor dynamics gate cortical information flow",
    "  Correction : Attractor dynamics",
    "Erratum: Attractor dynamics gate cortical information flow",
    "Erratum to: Attractor dynamics",
    "ERRATUM for Attractor dynamics",
    "Corrigendum: Attractor dynamics",
    "Corrigendum to “Attractor dynamics” [Neuron 109 (2021)]",
    "Correction to “Attractor dynamics gate cortical information flow”",
    'Correction to "Attractor dynamics gate cortical information flow"',
    "Correction for Finkelstein et al., Attractor dynamics gate cortical information flow",
    "Correction for Inagaki et al. Attractor dynamics",
    "Retraction: Attractor dynamics",
    "Retraction Note: Attractor dynamics",
    "Retraction notice to “Attractor dynamics” [Neuron 109 (2021)]",
    "Decision letter: Attractor dynamics gate cortical information flow",
    "Author response: Attractor dynamics gate cortical information flow",
    "Review of: Attractor dynamics",
    "Reviewer #2 (Public Review): Attractor dynamics",
    "Reviewer 1 comments",
    "Referee report for: Attractor dynamics",
    "Faculty Opinions recommendation of Attractor dynamics gate cortical information flow.",
]


@pytest.mark.parametrize("title", REAL_PAPERS)
def test_a_real_paper_is_never_dropped_by_its_title(title):
    assert not P.is_notice(title)
    assert not P.is_notice(title, "article")


@pytest.mark.parametrize("title", NOTICES)
def test_notices_are_dropped_by_title(title):
    assert P.is_notice(title)


def test_openalex_type_catches_notices_whatever_the_title():
    for work_type in ("peer-review", "erratum", "retraction"):
        assert P.is_notice("Attractor dynamics gate cortical information flow", work_type)
    for work_type in ("article", "preprint", "review", "dataset", None, ""):
        assert not P.is_notice("Attractor dynamics gate cortical information flow", work_type)
    assert not P.is_notice(None) and not P.is_notice(None, None)


def test_author_title_search_keeps_papers_that_start_like_a_notice(monkeypatch):
    def fake_get(session, url, **kw):
        return {"results": [
            {"doi": "https://doi.org/10.1/decision", "title": "Decision-making neurons in mouse frontal cortex",
             "publication_year": 2021, "type": "article"},
            {"doi": "https://doi.org/10.1/motion", "title": "Correction of motion artifacts in two-photon imaging",
             "publication_year": 2020, "type": "article"},
            {"doi": "https://doi.org/10.1/notice", "title": "Author Correction: Decision-making neurons",
             "publication_year": 2022, "type": "article"},
            {"doi": "https://doi.org/10.1/typed", "title": "Decision-making neurons in mouse frontal cortex",
             "publication_year": 2022, "type": "erratum"},
        ]}

    monkeypatch.setattr(P, "http_get_json", fake_get)
    found = P.find_author_title_matches(None, "Decision-making neurons in mouse frontal cortex", ["Svoboda, Karel"], 2021,
                                        telemetry=Telemetry(), per_query=4)
    assert [c["doi"] for c in found] == ["10.1/decision", "10.1/motion"]


def test_propose_keeps_a_candidate_that_starts_like_a_notice(monkeypatch):
    """B5 end to end: these two were dropped before the model or the reviewer saw them."""
    monkeypatch.setattr(P, "find_id_mentions", lambda *a, **k: [
        P._candidate("10.1/decision", P.FOUND_BY_ID_MENTION, {"query": "q"}),
        P._candidate("10.1/motion", P.FOUND_BY_ID_MENTION, {"query": "q"}),
        P._candidate("10.1/notice", P.FOUND_BY_ID_MENTION, {"query": "q"}),
        P._candidate("10.1/review", P.FOUND_BY_ID_MENTION, {"query": "q"})])
    monkeypatch.setattr(P, "find_author_title_matches", lambda *a, **k: [])
    works = {"10.1/decision": {"title": "Decision-making neurons in mouse frontal cortex", "type": "article"},
             "10.1/motion": {"title": "Correction of motion artifacts in two-photon imaging", "type": "article"},
             "10.1/notice": {"title": "Correction: Decision-making neurons in mouse frontal cortex", "type": "article"},
             "10.1/review": {"title": "Decision-making neurons in mouse frontal cortex", "type": "peer-review"}}
    monkeypatch.setattr(P, "fetch_work", lambda s, doi, telemetry: works[doi])
    monkeypatch.setattr(P, "call_llm_json", _llm({"choice": 1, "confidence": 9, "reasoning": "r"}))
    r = P.propose_for_dataset(None, CTX, telemetry=Telemetry(), use_memory=False)
    assert [c["doi"] for c in r["candidates"]] == ["10.1/decision", "10.1/motion"]
    assert r["status"] == "proposed" and r["choice_doi"] == "10.1/decision"


# --------------------------------------------------------------------------- #
# B6: a lookup that got no answer is an error to retry, never "no candidates"
# --------------------------------------------------------------------------- #

class FakeResponse:
    def __init__(self, status=200, data=None, headers=None, text=None):
        self.status_code = status
        self._data = data
        self.headers = headers or {}
        self.text = text if text is not None else ("" if data is None else "{}")

    def json(self):
        if self._data is None:
            raise ValueError("not JSON")
        return self._data

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code} error", response=self)


class FakeSession:
    """Answers every GET with the same response (or raises the same error) and counts the calls."""

    def __init__(self, response=None, error=None, by_url=None):
        self.response, self.error, self.by_url, self.urls = response, error, by_url or {}, []

    def get(self, url, **kw):
        self.urls.append(url)
        for part, answer in self.by_url.items():
            if part in url:
                if isinstance(answer, Exception):
                    raise answer
                return answer
        if self.error:
            raise self.error
        return self.response


@pytest.fixture
def no_sleep(monkeypatch):
    monkeypatch.setattr("utils.find_reuse_core.time.sleep", lambda s: None)


def test_get_json_tells_no_answer_from_nothing_found(monkeypatch):
    seen = {}

    def raising(transient):
        def get(session, url, **kw):
            seen.update(kw)
            raise HttpFetchFailed(url, "HTTP 503" if transient else "HTTP 400", 503 if transient else 400,
                                  transient=transient)
        return get

    monkeypatch.setattr(P, "http_get_json", raising(True))
    with pytest.raises(P.LookupFailed, match="OpenAlex lookup of 10.1/x: HTTP 503"):
        P._get_json(None, "u", telemetry=Telemetry(), what="OpenAlex lookup of 10.1/x", timeout=30)
    assert seen["raise_on_failure"] is True and seen["timeout"] == 30

    # Refused for good (a 400): asking again would not help, so the search goes on without it.
    monkeypatch.setattr(P, "http_get_json", raising(False))
    assert P._get_json(None, "u", telemetry=Telemetry(), what="x") is None

    # Not retried by the fetcher, but not an answer either: no status at all, or one outside the list.
    for status in (None, 200, 401, 403, 520):
        def unanswered(session, url, status=status, **kw):
            raise HttpFetchFailed(url, "no usable answer", status, transient=False)

        monkeypatch.setattr(P, "http_get_json", unanswered)
        with pytest.raises(P.LookupFailed):
            P._get_json(None, "u", telemetry=Telemetry(), what="x")

    monkeypatch.setattr(P, "http_get_json", lambda s, u, **kw: None)   # a 404
    assert P._get_json(None, "u", telemetry=Telemetry(), what="x") is None
    monkeypatch.setattr(P, "http_get_json", lambda s, u, **kw: {"ok": 1})
    assert P._get_json(None, "u", telemetry=Telemetry(), what="x") == {"ok": 1}


@pytest.mark.parametrize("session", [
    FakeSession(response=FakeResponse(503, text="busy")),
    FakeSession(response=FakeResponse(429, text="slow down")),
    FakeSession(response=FakeResponse(500, text="oops")),
    FakeSession(error=requests.Timeout("timed out")),
    FakeSession(error=requests.ConnectionError("reset")),
], ids=["503", "429", "500", "timeout", "connection"])
def test_every_search_raises_when_the_service_does_not_answer(session, no_sleep):
    tel = Telemetry()
    with pytest.raises(P.LookupFailed):
        P.find_id_mentions(session, "DANDI", "000060", telemetry=tel)
    with pytest.raises(P.LookupFailed):
        P.find_author_title_matches(session, CTX["title"], CTX["authors"], 2021, telemetry=tel)
    with pytest.raises(P.LookupFailed):
        P.fetch_work(session, "10.1/x", telemetry=tel)
    with pytest.raises(P.LookupFailed):
        P.search_work_by_title(session, "Attractor dynamics gate cortical information flow", telemetry=tel)
    assert tel.api_retry_count > 0


def test_an_answer_of_nothing_is_still_nothing(no_sleep):
    tel = Telemetry()
    missing = FakeSession(response=FakeResponse(404, text="not found"))
    assert P.fetch_work(missing, "10.1/x", telemetry=tel) is None
    assert len(missing.urls) == 1                      # a 404 is an answer: not retried

    empty = FakeSession(response=FakeResponse(200, {"resultList": {"result": []}, "results": []}))
    assert P.find_id_mentions(empty, "DANDI", "000060", telemetry=tel) == []
    assert P.find_author_title_matches(empty, CTX["title"], CTX["authors"], 2021, telemetry=tel) == []
    assert P.search_work_by_title(empty, "Attractor dynamics gate cortical information flow", telemetry=tel) is None

    # A request the service refuses for good (odd query, bad DOI) is skipped, not retried for ever.
    for status in sorted(P.REFUSED_FOR_GOOD_STATUSES - {404}):
        refused = FakeSession(response=FakeResponse(status, text="bad query"))
        assert P.find_id_mentions(refused, "DANDI", "000060", telemetry=tel) == [], status
        assert P.fetch_work(refused, "10.1/x", telemetry=tel) is None, status
        assert len(refused.urls) == 3                  # two Europe PMC queries and the lookup, none retried


@pytest.mark.parametrize("session", [
    FakeSession(response=FakeResponse(200, None, text="<html>Service maintenance</html>")),
    FakeSession(error=requests.exceptions.ChunkedEncodingError("connection broken mid-body")),
    FakeSession(error=requests.exceptions.ContentDecodingError("bad gzip")),
    FakeSession(response=FakeResponse(520, text="cloudflare")),
    FakeSession(response=FakeResponse(501, text="not implemented")),
    FakeSession(response=FakeResponse(401, text="bad key")),
    FakeSession(response=FakeResponse(403, text="blocked")),
    FakeSession(response=FakeResponse(408, text="request timeout")),
], ids=["html-200", "dropped-mid-body", "bad-encoding", "520", "501", "401", "403", "408"])
def test_failures_the_fetcher_does_not_retry_are_still_no_answer(session, no_sleep):
    """Found in review: these came back as "nothing found", so an outage could still end as no_candidates."""
    tel = Telemetry()
    with pytest.raises(P.LookupFailed):
        P.find_id_mentions(session, "DANDI", "000060", telemetry=tel)
    with pytest.raises(P.LookupFailed):
        P.find_author_title_matches(session, CTX["title"], CTX["authors"], 2021, telemetry=tel)
    with pytest.raises(P.LookupFailed):
        P.fetch_work(session, "10.1/x", telemetry=tel)
    with pytest.raises(P.LookupFailed):
        P.search_work_by_title(session, "Attractor dynamics gate cortical information flow", telemetry=tel)


def test_an_html_error_page_is_an_error_not_no_candidates(monkeypatch, no_sleep):
    session = FakeSession(response=FakeResponse(200, None, text="<html>Service maintenance</html>"))
    monkeypatch.setattr(P, "call_llm_json", lambda *a, **k: pytest.fail("no model call"))
    r = P.propose_for_dataset(session, CTX, telemetry=Telemetry())
    assert r["status"] == "error" and r["error_kind"] == "lookup_failed"


def test_a_spent_quota_is_not_slept_through(no_sleep):
    session = FakeSession(response=FakeResponse(429, headers={"Retry-After": "40000"}, text="quota"))
    with pytest.raises(ApiQuotaExhausted):
        P.fetch_work(session, "10.1/x", telemetry=Telemetry())


def test_an_outage_is_an_error_not_no_candidates(monkeypatch, no_sleep):
    """B6 as it happened: every lookup failed and the dataset was saved as no_candidates."""
    monkeypatch.setattr(P, "call_llm_json", lambda *a, **k: pytest.fail("no model call during an outage"))
    r = P.propose_for_dataset(FakeSession(response=FakeResponse(503, text="busy")), CTX, telemetry=Telemetry())
    assert r["status"] == "error" and r["error_kind"] == "lookup_failed" and not r["fatal"]
    assert r["candidates"] == [] and r["cost_usd"] == 0.0
    assert "Europe PMC search for DANDI 000060" in r["error"] and "503" in r["error"]


def test_openalex_down_while_europe_pmc_answers_is_an_error(monkeypatch, no_sleep):
    session = FakeSession(by_url={
        "europepmc": FakeResponse(200, {"hitCount": 1, "resultList": {"result": [
            {"doi": "10.1/found", "title": "Attractor dynamics", "pubYear": "2021"}]}}),
        "openalex": FakeResponse(503, text="busy"),
    })
    monkeypatch.setattr(P, "call_llm_json", lambda *a, **k: pytest.fail("no model call"))
    r = P.propose_for_dataset(session, CTX, telemetry=Telemetry())
    assert r["status"] == "error" and r["error_kind"] == "lookup_failed"
    assert "OpenAlex author and title search" in r["error"]


def test_a_failed_candidate_lookup_is_an_error_and_keeps_the_memory_cost(monkeypatch, searches):
    """The candidates were found, then OpenAlex stopped answering: before, all were dropped as unknown."""
    def down(s, doi, telemetry):
        raise P.LookupFailed(f"OpenAlex lookup of {doi}: HTTP 503 (status=503)")

    monkeypatch.setattr(P, "fetch_work", down)
    monkeypatch.setattr(P, "call_llm_json", lambda *a, **k: pytest.fail("no choice from an incomplete list"))
    r = P.propose_for_dataset(None, CTX, telemetry=Telemetry())
    assert r["status"] == "error" and r["error_kind"] == "lookup_failed" and not r["fatal"]
    assert r["cost_usd"] == pytest.approx(0.001) and r["memory"]["outcome"] == "doi_checked"
    assert r["candidates"] == []


def test_one_lookup_failing_among_many_is_still_an_error(monkeypatch, searches):
    def flaky(s, doi, telemetry):
        if doi == "10.1/primary":
            raise P.LookupFailed("OpenAlex lookup of 10.1/primary: Timeout (status=None)")
        return {"title": "Something", "year": 2021}

    monkeypatch.setattr(P, "fetch_work", flaky)
    monkeypatch.setattr(P, "call_llm_json", lambda *a, **k: pytest.fail("no choice from an incomplete list"))
    assert P.propose_for_dataset(None, CTX, telemetry=Telemetry())["status"] == "error"


def test_a_paper_openalex_does_not_know_is_dropped_and_the_search_goes_on(monkeypatch, searches):
    known = {"10.1/primary": {"title": "Attractor dynamics", "year": 2021}}
    monkeypatch.setattr(P, "fetch_work", lambda s, doi, telemetry: known.get(doi))
    monkeypatch.setattr(P, "call_llm_json", _llm({"choice": 1, "confidence": 9, "reasoning": "r"}))
    r = P.propose_for_dataset(None, CTX, telemetry=Telemetry())
    assert r["status"] == "proposed" and [c["doi"] for c in r["candidates"]] == ["10.1/primary"]


def test_nothing_known_to_openalex_is_no_candidates(monkeypatch, searches):
    """Every lookup answered "not found": that is a real negative result."""
    monkeypatch.setattr(P, "fetch_work", lambda s, doi, telemetry: None)
    monkeypatch.setattr(P, "call_llm_json", lambda *a, **k: pytest.fail("nothing to choose from"))
    assert P.propose_for_dataset(None, CTX, telemetry=Telemetry())["status"] == "no_candidates"


def test_memory_check_that_could_not_run_keeps_the_answer_and_its_cost(monkeypatch):
    monkeypatch.setattr(P, "call_llm_json", _llm({"found": True, "doi": "10.1038/s41593-021-00840-6",
                                                  "title": "Attractor dynamics gate cortical information flow"},
                                                 cost=0.004))

    def down(s, doi, telemetry):
        raise P.LookupFailed("OpenAlex lookup of 10.1038/s41593-021-00840-6: HTTP 503 (status=503)")

    monkeypatch.setattr(P, "fetch_work", down)
    cands, rec = P.llm_memory_candidate(None, CTX, telemetry=Telemetry(), model="x/y", reasoning_effort=None)
    assert cands == [] and rec["outcome"] == "lookup_failed" and "HTTP 503" in rec["lookup_error"]
    assert rec["answer"]["doi"] == "10.1038/s41593-021-00840-6" and rec["usage"] == {"cost": 0.004}

    monkeypatch.setattr(P, "find_id_mentions", lambda *a, **k: [])
    monkeypatch.setattr(P, "find_author_title_matches", lambda *a, **k: [])
    r = P.propose_for_dataset(None, CTX, telemetry=Telemetry())
    assert r["status"] == "error" and r["error_kind"] == "lookup_failed" and not r["fatal"]
    assert r["cost_usd"] == pytest.approx(0.004) and r["memory"]["outcome"] == "lookup_failed"


def test_memory_title_search_that_could_not_run_is_a_failed_lookup(monkeypatch):
    monkeypatch.setattr(P, "call_llm_json", _llm({"found": True, "doi": "10.1038/wrong", "title": "Attractor dynamics"}))
    monkeypatch.setattr(P, "fetch_work", lambda s, doi, telemetry: None)

    def down(s, t, telemetry):
        raise P.LookupFailed("OpenAlex title search: Timeout (status=None)")

    monkeypatch.setattr(P, "search_work_by_title", down)
    cands, rec = P.llm_memory_candidate(None, CTX, telemetry=Telemetry(), model="x/y", reasoning_effort=None)
    assert cands == [] and rec["outcome"] == "lookup_failed"


def test_a_spent_quota_stops_the_batch(monkeypatch):
    def spent(*a, **k):
        raise ApiQuotaExhausted("https://api.openalex.org/works", 40000, 429)

    monkeypatch.setattr(P, "find_id_mentions", lambda *a, **k: [])
    monkeypatch.setattr(P, "find_author_title_matches", spent)
    monkeypatch.setattr(P, "call_llm_json", lambda *a, **k: pytest.fail("no model call once the quota is spent"))
    r = P.propose_for_dataset(None, CTX, telemetry=Telemetry())
    assert r["status"] == "error" and r["error_kind"] == "quota_exhausted" and r["fatal"]
    assert "api.openalex.org" in r["error"]

    # The same when the quota runs out inside the memory check.
    monkeypatch.setattr(P, "find_author_title_matches", lambda *a, **k: [])
    monkeypatch.setattr(P, "call_llm_json", _llm({"found": True, "doi": "10.1/x", "title": "T"}, cost=0.002))
    monkeypatch.setattr(P, "fetch_work", spent)
    r = P.propose_for_dataset(None, CTX, telemetry=Telemetry())
    assert r["status"] == "error" and r["error_kind"] == "quota_exhausted" and r["fatal"]
    assert r["cost_usd"] == pytest.approx(0.002)


def test_a_memory_question_the_model_did_not_answer_is_an_error(monkeypatch):
    """Found in review: a failed model call counted as "the model knows no paper"."""
    monkeypatch.setattr(P, "find_id_mentions", lambda *a, **k: [])
    monkeypatch.setattr(P, "find_author_title_matches", lambda *a, **k: [])
    monkeypatch.setattr(P, "call_llm_json", lambda *a, **k: {
        "data": None, "usage": {"cost": 0.003}, "error": "hit the 6000-token cap", "error_kind": "truncated_response",
        "fatal": False})
    r = P.propose_for_dataset(None, CTX, telemetry=Telemetry())
    assert r["status"] == "error" and r["error_kind"] == "truncated_response" and not r["fatal"]
    assert r["error"] == "The from-memory question failed: hit the 6000-token cap"
    assert r["cost_usd"] == pytest.approx(0.003) and r["memory"]["outcome"] == "error"

    # Even when the other searches found papers: the list is incomplete, so no choice is asked for.
    monkeypatch.setattr(P, "find_id_mentions", lambda *a, **k: [P._candidate("10.1/a", P.FOUND_BY_ID_MENTION, {})])
    assert P.propose_for_dataset(None, CTX, telemetry=Telemetry())["status"] == "error"


def test_a_memory_answer_of_not_found_is_a_real_answer(monkeypatch):
    monkeypatch.setattr(P, "find_id_mentions", lambda *a, **k: [])
    monkeypatch.setattr(P, "find_author_title_matches", lambda *a, **k: [])
    monkeypatch.setattr(P, "call_llm_json", _llm({"found": False}, cost=0.001))
    r = P.propose_for_dataset(None, CTX, telemetry=Telemetry())
    assert r["status"] == "no_candidates" and r["cost_usd"] == pytest.approx(0.001)
    assert r["memory"]["outcome"] == "not_found"


# ----------------- Shared search results and lookups (evals/primary_paper) ----------------- #

def test_propose_uses_search_results_it_is_given(monkeypatch):
    monkeypatch.setattr(P, "fetch_work", lambda s, doi, telemetry: {"title": "A paper", "year": 2021})
    monkeypatch.setattr(P, "find_id_mentions", lambda *a, **k: pytest.fail("searched again"))
    monkeypatch.setattr(P, "find_author_title_matches", lambda *a, **k: pytest.fail("searched again"))
    monkeypatch.setattr(P, "llm_memory_candidate", lambda *a, **k: ([], {"outcome": "not_found"}))
    monkeypatch.setattr(P, "call_llm_json", _llm({"choice": 1, "confidence": 9, "reasoning": "r"}))
    groups = [[P._candidate("10.1/a", P.FOUND_BY_ID_MENTION, {"query": "q"})], []]
    result = P.propose_for_dataset(requests.Session(), CTX, telemetry=Telemetry(), search_groups=groups)
    assert result["status"] == "proposed" and result["choice_doi"] == "10.1/a"
    # What was given is not changed, so the next model starts from the same list.
    assert groups == [[{"doi": "10.1/a", "found_by": [P.FOUND_BY_ID_MENTION],
                        "evidence": {P.FOUND_BY_ID_MENTION: {"query": "q"}}}], []]


def test_search_candidates_is_the_two_model_free_searches(monkeypatch):
    monkeypatch.setattr(P, "find_id_mentions", lambda s, src, ds, telemetry: [f"{src}:{ds}"])
    monkeypatch.setattr(P, "find_author_title_matches", lambda s, title, authors, year, telemetry: [title, year])
    ctx = {"source": "DANDI", "dataset_id": "000020", "title": "T", "authors": ["A B"], "created": 2020}
    assert P.search_candidates(requests.Session(), ctx, telemetry=Telemetry()) == [["DANDI:000020"], ["T", 2020]]


def test_work_cache_looks_each_paper_up_once_and_never_remembers_a_failure(monkeypatch):
    looked_up = []

    def fetch(session, doi, telemetry):
        looked_up.append(doi)
        if doi == "10.1/down":
            raise P.LookupFailed("no answer")
        return {"title": "A real paper", "year": 2021} if doi == "10.1/A" else None

    monkeypatch.setattr(P, "fetch_work", fetch)
    cache = {}
    for _ in range(2):
        assert P._lookup_work(None, "10.1/A", telemetry=Telemetry(), cache=cache)["title"] == "A real paper"
        assert P._lookup_work(None, "10.1/unknown", telemetry=Telemetry(), cache=cache) is None
        with pytest.raises(P.LookupFailed):
            P._lookup_work(None, "10.1/down", telemetry=Telemetry(), cache=cache)
    assert looked_up == ["10.1/A", "10.1/unknown", "10.1/down", "10.1/down"]
    assert set(cache) == {"10.1/a", "10.1/unknown"}
    assert P._lookup_work(None, "10.1/A", telemetry=Telemetry(), cache=None)["year"] == 2021    # no cache: asks again
    assert looked_up[-1] == "10.1/A"
