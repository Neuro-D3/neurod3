"""
Tests for tool / specification papers (utils/tool_papers.py): the DOI list,
the OpenNeuro resolver keeping them out of the primary papers, and the
classifier's include_tool_papers toggle.

No network and no database: the resolver's HTTP helpers are replaced.
"""

import pytest

from utils import openneuro_paper_resolution as R
from utils.tool_papers import (
    is_tool_paper,
    mark_tool_papers,
    split_tool_dois,
    tool_map_upsert_sql,
    tool_paper_label,
    tool_tables,
)

MNE_BIDS = "10.21105/joss.01896"
EEG_BIDS = "10.1038/s41597-019-0104-8"
REAL = "10.1016/j.neuroimage.2020.117001"


class TestList:
    def test_label_is_case_insensitive(self):
        assert tool_paper_label(MNE_BIDS) == "MNE-BIDS"
        assert tool_paper_label("10.7554/eLife.61834") == "SpikeInterface"
        assert tool_paper_label(" 10.1038/SDATA.2018.110 ") == "MEG-BIDS"

    def test_real_papers_and_junk_are_not_tools(self):
        assert not is_tool_paper(REAL)
        assert not is_tool_paper(None)
        assert not is_tool_paper("")

    def test_split_keeps_order(self):
        assert split_tool_dois([REAL, MNE_BIDS, "10.1/x", EEG_BIDS]) == ([REAL, "10.1/x"], [MNE_BIDS, EEG_BIDS])

    def test_mark_sets_label_only_on_tools(self):
        papers = mark_tool_papers([{"doi": MNE_BIDS}, {"doi": REAL}])
        assert papers[0]["tool_paper"] == "MNE-BIDS"
        assert "tool_paper" not in papers[1]

    def test_table_names(self):
        assert tool_tables("openneuro") == (
            "openneuro_tool_paper_map",
            "openneuro_tool_paper_citations",
            "openneuro_tool_paper_citation_classifications",
        )
        sql = tool_map_upsert_sql("dandi", "dandi_id")
        assert "INSERT INTO dandi_tool_paper_map (dandi_id, paper_doi, tool_label" in sql
        assert "ON CONFLICT (dandi_id, paper_doi)" in sql


@pytest.fixture
def resolver(monkeypatch):
    """The OpenNeuro resolver with its HTTP helpers replaced; records title searches."""
    state = {"readme": "", "title_searches": [], "title_result": []}

    monkeypatch.setattr(R, "fetch_openneuro_metadata", lambda **kw: {"readme": state["readme"]})
    monkeypatch.setattr(R, "resolve_crossref_metadata",
                        lambda session, doi, **kw: {"title": f"Title of {doi}", "authors": ["A"]})
    monkeypatch.setattr(R, "resolve_openalex_work",
                        lambda session, doi, **kw: {"openalex_id": f"W-{doi}"})
    monkeypatch.setattr(R, "resolve_zenodo_metadata", lambda session, doi, **kw: {})

    def title_search(session, title, **kw):
        state["title_searches"].append(title)
        return list(state["title_result"])

    monkeypatch.setattr(R, "_try_title_search", title_search)

    def run(readme, title="A long enough dataset title for the title search to run"):
        state["readme"] = readme
        return R.resolve_papers_for_openneuro_dataset(
            dataset_id="ds000001", dataset_title=title, dataset_description=None)

    state["run"] = run
    return state


class TestOpenNeuroResolver:
    def test_primary_and_tool_dois_no_title_search(self, resolver):
        result = resolver["run"](f"Data from doi:{REAL}. Converted with MNE-BIDS doi:{MNE_BIDS}.")
        by_doi = {p["doi"]: p for p in result.papers}
        assert set(by_doi) == {REAL, MNE_BIDS}
        assert "tool_paper" not in by_doi[REAL]
        assert by_doi[MNE_BIDS]["tool_paper"] == "MNE-BIDS"
        assert by_doi[MNE_BIDS]["title"] == f"Title of {MNE_BIDS}"
        assert resolver["title_searches"] == []

    def test_only_tool_dois_runs_title_search(self, resolver):
        resolver["title_result"] = [{"doi": REAL, "title": "The real paper", "source": "title_search"}]
        result = resolver["run"](f"Cite MNE-BIDS ({MNE_BIDS}) and EEG-BIDS ({EEG_BIDS}).")
        assert len(resolver["title_searches"]) == 1
        tools = sorted(p["doi"] for p in result.papers if p.get("tool_paper"))
        primary = [p["doi"] for p in result.papers if not p.get("tool_paper")]
        assert tools == sorted([MNE_BIDS, EEG_BIDS])
        assert primary == [REAL]

    def test_only_tool_dois_and_no_title_match_returns_tools_only(self, resolver):
        result = resolver["run"](f"Converted with MNE-BIDS {MNE_BIDS}")
        assert [p["doi"] for p in result.papers] == [MNE_BIDS]
        assert result.papers[0]["tool_paper"] == "MNE-BIDS"
        assert result.reason is None

    def test_no_dois_unchanged(self, resolver):
        result = resolver["run"]("No DOI here.")
        assert result.papers == []
        assert result.reason == "no_dois_found"


class TestClassifierToggle:
    @pytest.fixture(autouse=True)
    def dag(self):
        pytest.importorskip("airflow")
        import paper_reuse_classification as D
        return D

    def test_off_by_default(self, dag):
        assert [r[0] for r in dag._citation_table_sources_for_filter("all")] == ["dandi", "openneuro", "crcns", "sparc"]
        param = dag._build_dag_params()["include_tool_papers"]
        assert getattr(param, "value", param) is False

    def test_on_adds_tool_tables_after_primary(self, dag):
        names = [r[0] for r in dag._citation_table_sources_for_filter("all", include_tool_papers=True)]
        assert names == ["dandi", "openneuro", "crcns", "sparc",
                         "dandi_tool", "openneuro_tool", "crcns_tool", "sparc_tool"]
        rows = dag._citation_table_sources_for_filter("OpenNeuro", include_tool_papers=True)
        assert rows == [
            ("openneuro", "openneuro_paper_citations", "openneuro_paper_citation_classifications", "openneuro_id"),
            ("openneuro_tool", "openneuro_tool_paper_citations",
             "openneuro_tool_paper_citation_classifications", "openneuro_id"),
        ]

    def test_tool_source_uses_the_archives_dataset(self, dag):
        assert dag._UNIFIED_SOURCE_LABEL["openneuro_tool"] == "OpenNeuro"
        assert dag._DATASET_TABLE["sparc_tool"] == "sparc_dataset"
        assert dag._SOURCE_ROWS["dandi_tool"][2] == "dandi_tool_paper_citation_classifications"
