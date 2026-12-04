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
