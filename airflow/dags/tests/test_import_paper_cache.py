"""
utils.import_paper_cache: importing another paper-text-fetcher cache into ours,
on throwaway folders.
"""

import json

import pytest

pytest.importorskip("paper_text_fetcher")

from paper_text_fetcher.cache import TextCache, cache_filename  # noqa: E402

from utils import import_paper_cache as I  # noqa: E402

BODY = "Full article body. " * 50


def _write(folder, name, **entry):
    folder.mkdir(parents=True, exist_ok=True)
    (folder / name).write_text(json.dumps(entry), encoding="utf-8")


@pytest.fixture
def ben(tmp_path):
    src = tmp_path / "ben"
    # Old file naming ("/" -> "_"), no has_full_text flag: judged from content.
    _write(src, "10.1002_new.1.json", doi="10.1002/new.1", text=BODY, source="europe_pmc+crossref",
           cached_at="2026-01-03T00:00:00")
    # Current naming with the flag.
    _write(src, "10.1002%2Fnew.2.json", doi="10.1002/NEW.2", text=BODY, source="publisher_html",
           has_full_text=True, cached_at="2026-01-03T00:00:00")
    _write(src, "10.1002_meta.json", doi="10.1002/meta", text="An abstract.", source="crossref",
           has_full_text=False, cached_at="2026-01-03T00:00:00")
    _write(src, "10.1002_upgrade.json", doi="10.1002/upgrade", text=BODY, source="europe_pmc",
           has_full_text=True, cached_at="2026-01-03T00:00:00")
    _write(src, "10.1002_ours.json", doi="10.1002/ours", text="Ben's copy. " * 50, source="europe_pmc",
           has_full_text=True, cached_at="2026-01-03T00:00:00")
    (src / "._10.1002_new.1.json").write_bytes(b"\x00\x05\x16\x07Mac OS X")
    (src / "broken.json").write_text("{not json", encoding="utf-8")
    _write(src, "nodoi.json", text=BODY, source="x", has_full_text=True)
    _write(src, "numericdoi.json", doi=12345, text=BODY, source="x", has_full_text=True)
    (src / "preprint_cache").mkdir()
    return src


@pytest.fixture
def ours(tmp_path):
    target = tmp_path / "ours"
    cache = TextCache(target, metadata_ttl_days=None)
    cache.put("10.1002/upgrade", "Only an abstract.", "crossref", False)
    cache.put("10.1002/ours", "Our full text. " * 50, "ncbi_pmc", True)
    return target


def test_lists_without_writing(ben, ours, monkeypatch):
    monkeypatch.setattr(I, "_is_full", lambda e: e.get("has_full_text", True))
    before = sorted(p.name for p in ours.iterdir())
    counts = I.import_cache(ben, ours, report=lambda _: None)
    assert counts == {
        "added": 2, "replaced": 1, "already_full": 1, "metadata_only": 1,
        "macos_junk": 1, "unreadable": 1, "no_doi": 2, "write_failed": 0,
    }
    assert sorted(p.name for p in ours.iterdir()) == before


def test_imports_full_text_and_never_overwrites_ours(ben, ours, monkeypatch):
    monkeypatch.setattr(I, "_is_full", lambda e: e.get("has_full_text", True))
    counts = I.import_cache(ben, ours, apply=True, report=lambda _: None)
    assert (counts["added"], counts["replaced"], counts["already_full"]) == (2, 1, 1)

    cache = TextCache(ours, metadata_ttl_days=None)
    assert cache.get("10.1002/new.1") == (BODY, "europe_pmc+crossref", True)
    assert cache.get("10.1002/new.2")[2] is True          # DOI lowercased
    assert cache.get("10.1002/upgrade") == (BODY, "europe_pmc", True)
    assert cache.get("10.1002/ours")[0].startswith("Our full text.")
    assert cache.get("10.1002/meta") is None
    # Written under the current file name and format.
    entry = json.loads((ours / cache_filename("10.1002/new.1")).read_text(encoding="utf-8"))
    assert entry["has_full_text"] is True and entry["doi"] == "10.1002/new.1"


def test_rerun_finds_nothing_to_do(ben, ours, monkeypatch):
    monkeypatch.setattr(I, "_is_full", lambda e: e.get("has_full_text", True))
    I.import_cache(ben, ours, apply=True, report=lambda _: None)
    again = I.import_cache(ben, ours, apply=True, report=lambda _: None)
    assert (again["added"], again["replaced"], again["already_full"]) == (0, 0, 4)


def test_progress_is_a_percentage_of_the_source(tmp_path):
    src = tmp_path / "many"
    for i in range(40):
        _write(src, f"10.1_{i}.json", doi=f"10.1/{i}", text=BODY, source="x", has_full_text=True)
    lines = []
    I.import_cache(src, tmp_path / "ours", label="Ben's paper cache", report=lines.append, step_percent=25)
    assert [line.split(" (")[0] for line in lines] == [
        "Iterated through 25% of Ben's paper cache",
        "Iterated through 50% of Ben's paper cache",
        "Iterated through 75% of Ben's paper cache",
        "Iterated through 100% of Ben's paper cache",
    ]
    assert lines[-1].endswith("(40 of 40 files): 40 to add, 0 to replace, 0 already full text")


def test_empty_source_reports_once(tmp_path):
    (tmp_path / "empty").mkdir()
    lines = []
    assert I.import_cache(tmp_path / "empty", tmp_path / "ours", report=lines.append)["added"] == 0
    assert lines == ["Iterated through 100% of " + str(tmp_path / "empty") + " (0 of 0 files): 0 to add, 0 to replace, 0 already full text"]


def test_full_text_flag_wins_and_unflagged_entries_are_judged_by_the_fetcher(monkeypatch):
    import paper_text_fetcher.validation as V

    seen = []
    monkeypatch.setattr(V, "is_full_text", lambda text, source: seen.append(source) or source == "europe_pmc")
    assert I._is_full({"has_full_text": False, "text": BODY, "source": "europe_pmc"}) is False
    assert I._is_full({"has_full_text": True, "text": "x", "source": "crossref"}) is True
    assert seen == []
    assert I._is_full({"text": BODY, "source": "europe_pmc"}) is True
    assert I._is_full({"text": BODY, "source": "crossref"}) is False
    assert seen == ["europe_pmc", "crossref"]


def test_full_text_written_meanwhile_is_not_overwritten(ben, ours, monkeypatch):
    """Ours is read just before each write: full text a DAG stored after the
    import started (here: before the import reaches the DOI) is kept."""
    monkeypatch.setattr(I, "_is_full", lambda e: e.get("has_full_text", True))
    TextCache(ours, metadata_ttl_days=None).put("10.1002/upgrade", "DAG full text. " * 50, "ncbi_pmc", True)
    counts = I.import_cache(ben, ours, apply=True, report=lambda _: None)
    assert (counts["replaced"], counts["already_full"]) == (0, 2)
    assert TextCache(ours, metadata_ttl_days=None).get("10.1002/upgrade")[0].startswith("DAG full text.")
