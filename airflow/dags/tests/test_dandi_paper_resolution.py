"""
utils.paper_resolution: which DANDI relatedResource links become primary
papers. Metadata shapes are copied from real dandisets (draft versions,
December 2026); no network.
"""

import pytest

pytest.importorskip("requests")

from utils import paper_resolution as R  # noqa: E402


@pytest.mark.parametrize("url, doi", [
    ("https://www.biorxiv.org/content/10.1101/2021.03.09.434621v2", "10.1101/2021.03.09.434621"),   # 000115
    ("https://www.biorxiv.org/content/10.1101/2020.03.31.018820v1", "10.1101/2020.03.31.018820"),   # 000023
    ("https://www.biorxiv.org/content/10.64898/2026.04.10.717727v1?", "10.64898/2026.04.10.717727"),  # 001950, new prefix
    ("https://www.biorxiv.org/content/10.1101/2021.03.09.434621v2.full.pdf", "10.1101/2021.03.09.434621"),
    ("https://www.biorxiv.org/content/10.1101/2021.03.09.434621.full", "10.1101/2021.03.09.434621"),
    ("https://www.medrxiv.org/content/10.1101/2020.04.09.20059808v3", "10.1101/2020.04.09.20059808"),
])
def test_preprint_page_urls_give_their_doi(url, doi):
    assert R._extract_doi_from_resource({"url": url}) == doi


def _resolve(monkeypatch, dandiset_id, resources, description=None):
    meta = {"relatedResource": resources, "description": description}
    monkeypatch.setattr(R, "_get_dandiset_version_metadata", lambda *a, **k: meta)
    monkeypatch.setattr(R, "resolve_crossref_metadata", lambda *a, **k: {})
    monkeypatch.setattr(R, "resolve_openalex_work", lambda *a, **k: {})
    monkeypatch.setattr(R, "resolve_zenodo_metadata", lambda *a, **k: {})
    result = R.resolve_papers_for_dandiset(dandiset_id=dandiset_id, dandiset_title=None,
                                           dandiset_description=None, dandiset_version="draft")
    return [(p["doi"], p["relation_type"]) for p in result.papers]


def test_describes_link_to_a_preprint_page_is_the_primary_paper(monkeypatch):
    # 000115: both links say Describes; the journal page has no DOI in it.
    assert _resolve(monkeypatch, "000115", [
        {"url": "https://www.cell.com/neuron/fulltext/S0896-6273(21)00573-0", "relation": "dcite:Describes",
         "name": "Hippocampal replay reflects specific past experiences rather than a plan for subsequent choice"},
        {"url": "https://www.biorxiv.org/content/10.1101/2021.03.09.434621v2", "relation": "dcite:Describes",
         "name": "Hippocampal replay reflects specific past experiences rather than a plan for subsequent choice"},
    ]) == [("10.1101/2021.03.09.434621", "dcite:Describes")]


def test_describes_link_that_is_not_a_paper_is_skipped(monkeypatch):
    # 000165: a GitHub repository next to the preprint.
    assert _resolve(monkeypatch, "000165", [
        {"url": "https://www.biorxiv.org/content/10.1101/2021.01.04.425303v1", "relation": "dcite:Describes"},
        {"url": "https://github.com/emilyasterjones/interneurons_modulate_drive", "relation": "dcite:Describes"},
    ]) == [("10.1101/2021.01.04.425303", "dcite:Describes")]


def test_excluded_papers_are_left_out_from_links_and_description(monkeypatch):
    # 000336 links two background reviews and another dataset's paper as Describes.
    papers = _resolve(monkeypatch, "000336", [
        {"identifier": "10.1016/j.tins.2012.11.006", "relation": "dcite:Describes", "resourceType": "dcite:JournalArticle"},
        {"identifier": "10.1016/j.neuron.2018.10.003", "relation": "dcite:Describes", "resourceType": "dcite:JournalArticle"},
        {"identifier": "10.1038/s41597-023-02214-y", "relation": "dcite:Describes", "resourceType": "dcite:JournalArticle"},
        {"identifier": "1810.11393", "relation": "dcite:Describes", "resourceType": "dcite:Preprint"},
    ], description="See also https://doi.org/10.1038/S41597-023-02214-Y.")
    assert papers == []
    # Only for that dandiset.
    assert _resolve(monkeypatch, "000037", [
        {"identifier": "10.1038/s41597-023-02214-y", "relation": "dcite:IsDescribedBy",
         "resourceType": "dcite:JournalArticle"},
    ]) == [("10.1038/s41597-023-02214-y", "dcite:IsDescribedBy")]


def test_secondary_relations_still_need_the_flag(monkeypatch):
    assert _resolve(monkeypatch, "000999", [
        {"identifier": "doi:10.1/cited", "relation": "dcite:IsCitedBy", "resourceType": "dcite:JournalArticle"},
    ]) == []


def test_reviewer_confirmed_papers_are_added_for_their_dandiset(monkeypatch):
    # 000020 names no paper in its metadata; find_reuse's reviewer confirmed one.
    assert _resolve(monkeypatch, "000020", []) == [("10.1016/j.cell.2020.09.057", "confirmed")]
    monkeypatch.setitem(R.CONFIRMED_PRIMARY_PAPERS, "000999", {"10.1/Confirmed": "", "10.1/linked": ""})
    papers = _resolve(monkeypatch, "000999", [
        {"identifier": "doi:10.1/LINKED", "relation": "dcite:IsDescribedBy", "resourceType": "dcite:JournalArticle"},
    ])
    # A paper DANDI already links keeps that source; the other is added.
    assert papers == [("10.1/LINKED", "dcite:IsDescribedBy"), ("10.1/Confirmed", "confirmed")]
    assert _resolve(monkeypatch, "000998", []) == []


def test_an_excluded_paper_is_not_added_even_when_confirmed(monkeypatch):
    monkeypatch.setitem(R.CONFIRMED_PRIMARY_PAPERS, "000336", {"10.1016/J.TINS.2012.11.006": ""})
    assert _resolve(monkeypatch, "000336", []) == []


def test_confirmed_list_is_well_formed():
    from utils.confirmed_primary_papers import CONFIRMED_PRIMARY_PAPERS
    assert len(CONFIRMED_PRIMARY_PAPERS) == 86
    assert sum(len(v) for v in CONFIRMED_PRIMARY_PAPERS.values()) == 89
    for ds, papers in CONFIRMED_PRIMARY_PAPERS.items():
        assert ds.isdigit() and len(ds) == 6
        assert all(doi.startswith("10.") and isinstance(note, str) for doi, note in papers.items())


def _resolve_with_calls(monkeypatch, dandiset_id, reviewed_calls):
    monkeypatch.setattr(R, "_get_dandiset_version_metadata", lambda *a, **k: {"relatedResource": []})
    monkeypatch.setattr(R, "resolve_crossref_metadata", lambda *a, **k: {})
    monkeypatch.setattr(R, "resolve_openalex_work", lambda *a, **k: {})
    monkeypatch.setattr(R, "resolve_zenodo_metadata", lambda *a, **k: {})
    result = R.resolve_papers_for_dandiset(dandiset_id=dandiset_id, dandiset_title=None, dandiset_description=None,
                                           dandiset_version="draft", reviewed_calls=reviewed_calls)
    return [(p["doi"], p["source"]) for p in result.papers]


def test_review_tab_confirmations_become_primary_papers(monkeypatch):
    assert _resolve_with_calls(monkeypatch, "000999", {"primary": {"10.7554/elife.12345"}}) == [
        ("10.7554/elife.12345", R.REVIEW_TAB_SOURCE)]


def test_review_tab_rejection_overrides_the_find_reuse_file(monkeypatch):
    # 000020 is confirmed in utils/confirmed_primary_papers.py.
    file_doi = next(iter(R.CONFIRMED_PRIMARY_PAPERS["000020"]))
    assert _resolve_with_calls(monkeypatch, "000020", None) == [(file_doi, R.CONFIRMED_SOURCE)]
    assert _resolve_with_calls(monkeypatch, "000020", {"not_primary": {file_doi.lower()}}) == []
    # Unsure takes it off too: only a paper called primary is on the site.
    assert _resolve_with_calls(monkeypatch, "000020", {"unsure": {file_doi.lower()}}) == []


def test_review_tab_cannot_add_an_excluded_paper(monkeypatch):
    ds, papers = next(iter(R.EXCLUDED_PRIMARY_PAPERS.items()))
    excluded = next(iter(papers))
    assert _resolve_with_calls(monkeypatch, ds, {"primary": {excluded.lower()}}) == []
