"""
The home page's search box matches dataset ids as well as title, description
and authors, in the dataset list and in the filter counts alike. No database:
a fake connection records each query and its parameters.
"""

import asyncio
from contextlib import contextmanager

from psycopg import sql

import main as M


def _text(query) -> str:
    if isinstance(query, sql.Composable):
        try:
            return query.as_string(None)
        except TypeError:  # older psycopg wants a context
            return repr(query)
    return " ".join(str(query).split())


class FakeCursor:
    def __init__(self, log):
        self.log = log
        self._rows = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, query, params=None):
        text = _text(query)
        self.log.append((text, list(params or [])))
        if "EXISTS" in text:
            self._rows = [{"exists": True}]
        elif "COUNT(*)" in text and "total" in text:
            self._rows = [{"total": 0}]
        else:
            self._rows = []

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return list(self._rows)


class FakeConnection:
    def __init__(self, log):
        self.log = log

    def cursor(self, *args, **kwargs):
        return FakeCursor(self.log)


def _run(monkeypatch, endpoint, **kwargs):
    log = []

    @contextmanager
    def fake_connection():
        yield FakeConnection(log)

    monkeypatch.setattr(M, "get_db_connection", fake_connection)
    asyncio.run(endpoint(**kwargs))
    return log


def _searched(log, pattern):
    """The queries that filter on the search term, with how often each passes it."""
    return [(text, params.count(pattern)) for text, params in log if pattern in params]


def test_search_sql_matches_the_dataset_id():
    clause = M._DATASET_SEARCH_SQL.format(p="d.")
    assert "d.dataset_id ILIKE %s" in clause
    assert clause.count("%s") == M._DATASET_SEARCH_PARAMS


def test_dataset_list_searches_ids(monkeypatch):
    log = _run(monkeypatch, M.get_datasets, source=None, modality=None, search="ds003876",
               limit=50, offset=0, sort_by="published", sort_order="desc")
    searched = _searched(log, "%ds003876%")
    assert searched, "the search term never reached a query"
    for text, n in searched:
        assert n == M._DATASET_SEARCH_PARAMS
        assert "dataset_id ILIKE" in text


def test_filter_counts_search_ids(monkeypatch):
    log = _run(monkeypatch, M.get_dataset_stats, source=None, modality=None, search="ds003876")
    searched = _searched(log, "%ds003876%")
    assert len(searched) == 3  # counts by archive, by modality, and the total
    for _, n in searched:
        assert n == M._DATASET_SEARCH_PARAMS
