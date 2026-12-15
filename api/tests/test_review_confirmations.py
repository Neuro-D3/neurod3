"""
main._attach_review_confirmations: an AI-found primary paper gets who confirmed
it and when, from primary_paper_candidates. A fake dict-row cursor stands in
for Postgres.
"""

from datetime import datetime, timezone

import main as M


class FakeCursor:
    def __init__(self, table=True, calls=()):
        self.table = table
        self.calls = list(calls)
        self.queries = []
        self._rows = []

    def execute(self, sql, params=None):
        s = " ".join(sql.split())
        self.queries.append(s)
        if "to_regclass" in s:
            self._rows = [{"ok": self.table}]
        elif "primary_paper_candidates" in s:
            self._rows = list(self.calls)
        else:
            self._rows = []

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return list(self._rows)


WHEN = datetime(2026, 12, 15, 2, 30, tzinfo=timezone.utc)


def test_confirmed_paper_gets_reviewer_and_date():
    papers = [
        {"paper_doi": "10.1523/JNEUROSCI.1009-23.2023", "doi_source": "primary_paper_review"},
        {"paper_doi": "10.1/linked", "doi_source": "relatedResource"},
    ]
    cur = FakeCursor(calls=[{"doi": "10.1523/jneurosci.1009-23.2023", "reviewed_by": "NathanielRose",
                             "reviewed_at": WHEN, "found_by": ["author_title_search"]}])
    M._attach_review_confirmations(cur, "DANDI", "000336", papers)
    assert papers[0]["review_confirmation"] == {"reviewed_by": "NathanielRose", "reviewed_at": WHEN.isoformat(),
                                                "found_by": ["author_title_search"]}
    assert "review_confirmation" not in papers[1]


def test_no_query_when_no_paper_was_ai_found():
    cur = FakeCursor()
    M._attach_review_confirmations(cur, "DANDI", "000001", [{"paper_doi": "10.1/x", "doi_source": "description"}])
    assert cur.queries == []


def test_missing_review_table_is_fine():
    papers = [{"paper_doi": "10.1/x", "doi_source": "find_reuse_review"}]
    cur = FakeCursor(table=False)
    M._attach_review_confirmations(cur, "DANDI", "000020", papers)
    assert "review_confirmation" not in papers[0]
