"""
Tests for the dataset page's tool_papers field (main._tool_papers): the tool and
specification papers mapped to a dataset, read from {prefix}_tool_paper_map. No
database: a fake dict-row cursor answers the schema lookups and the one query.
"""

import main as M


class FakeCursor:
    def __init__(self, tables=(), rows=()):
        self.tables = set(tables)
        self.rows = [dict(r) for r in rows]
        self.queries = []
        self._rows = []

    def execute(self, sql, params=None):
        s = " ".join(sql.split())
        self.queries.append((s, params))
        if "information_schema.tables" in s:
            self._rows = [{"exists": params[0] in self.tables}]
        elif "_tool_paper_map" in s:
            self._rows = list(self.rows)
        else:
            self._rows = []

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return list(self._rows)


MNE_BIDS = {
    "paper_doi": "10.21105/joss.01896",
    "tool_label": "MNE-BIDS",
    "paper_title": "MNE-BIDS: Organizing electrophysiological data into the BIDS format",
    "authors": ["Appelhoff, S."],
    "publication_year": 2019,
    "citing_papers_count": 517,
}


def test_lists_the_datasets_tool_papers_with_citing_counts():
    cur = FakeCursor(
        tables={"openneuro_tool_paper_map", "openneuro_tool_paper_citations", "papers"},
        rows=[MNE_BIDS],
    )
    assert M._tool_papers(cur, "OpenNeuro", "ds003876") == [MNE_BIDS]
    sql, params = cur.queries[-1]
    assert "FROM openneuro_tool_paper_map t" in sql
    assert "openneuro_tool_paper_citations" in sql
    assert "t.openneuro_id::text = %s" in sql
    assert params == ("ds003876",)


def test_counts_zero_citing_papers_without_a_citations_table():
    cur = FakeCursor(tables={"dandi_tool_paper_map", "papers"}, rows=[])
    assert M._tool_papers(cur, "DANDI", "000003") == []
    sql, _ = cur.queries[-1]
    assert "dandi_tool_paper_citations" not in sql
    assert "0 AS citing_papers_count" in sql


def test_empty_when_the_archive_has_no_tool_tables():
    cur = FakeCursor(tables={"papers", "crcns_paper_map"})
    assert M._tool_papers(cur, "CRCNS", "pvc-1") == []
    assert not any("_tool_paper_map t" in q for q, _ in cur.queries)


def test_empty_for_an_unknown_source():
    cur = FakeCursor(tables={"papers"})
    assert M._tool_papers(cur, "Nowhere", "x") == []
    assert cur.queries == []
