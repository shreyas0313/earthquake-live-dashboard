"""Tests for the export script. They use a fake HTTP session, so no Databricks or GitHub access is needed."""
import json
from datetime import datetime, timezone

import pytest

import export_gold as eg

NOW = datetime(2026, 12, 29, 4, 30, tzinfo=timezone.utc)
HOST = "https://dbc-test.cloud.databricks.com"


class FakeResponse:
    def __init__(self, payload, status=200):
        self._payload = payload
        self.status_code = status

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


def succeeded(columns, rows, statement_id="s1"):
    return {
        "statement_id": statement_id,
        "status": {"state": "SUCCEEDED"},
        "manifest": {"schema": {"columns": [{"name": n, "type_name": t} for n, t in columns]}},
        "result": {"data_array": rows},
    }


class FakeSession:
    """post() and get() return queued payloads in order. Each table gets one POST."""

    def __init__(self, posts, gets=()):
        self.posts = list(posts)
        self.gets = list(gets)
        self.sql = []

    def post(self, url, json=None, headers=None, timeout=None):
        self.sql.append(json["statement"])
        return FakeResponse(self.posts.pop(0))

    def get(self, url, headers=None, timeout=None):
        return FakeResponse(self.gets.pop(0))


def all_tables_ok():
    """One successful response per gold table, with one row each."""
    columns = [("event_date", "DATE"), ("events", "LONG"), ("max_magnitude", "DOUBLE"), ("ok", "BOOLEAN")]
    return [succeeded(columns, [["2026-12-29", "7", "6.1", "true"]], f"s{i}") for i in range(len(eg.TABLES))]


def no_sleep(_seconds):
    pass


def test_values_come_back_with_their_real_types():
    statement = succeeded(
        [("name", "STRING"), ("count", "LONG"), ("score", "DOUBLE"), ("flag", "BOOLEAN")],
        [["region-a", "3", "2.5", "false"], [None, None, None, None]],
    )
    assert eg.rows_from_result(statement) == [
        {"name": "region-a", "count": 3, "score": 2.5, "flag": False},
        {"name": None, "count": None, "score": None, "flag": None},
    ]


def test_an_empty_table_gives_no_rows():
    statement = {"status": {"state": "SUCCEEDED"}, "manifest": {"schema": {"columns": [{"name": "a"}]}}}
    assert eg.rows_from_result(statement) == []


def test_export_writes_every_file_when_all_tables_succeed(tmp_path):
    session = FakeSession(all_tables_ok())
    meta = eg.export_all(session, HOST, "token", "wh1", "workspace.earthquake", tmp_path,
                         now=NOW, sleep=no_sleep)

    for table in eg.TABLES:
        rows = json.loads((tmp_path / f"{table}.json").read_text(encoding="utf-8"))
        assert rows == [{"event_date": "2026-12-29", "events": 7, "max_magnitude": 6.1, "ok": True}]
    saved = json.loads((tmp_path / "meta.json").read_text(encoding="utf-8"))
    assert saved["generated_at"] == "2026-12-29T04:30:00+00:00"
    assert saved["rows"] == {table: 1 for table in eg.TABLES}
    assert meta == saved
    assert session.sql[0] == "SELECT * FROM workspace.earthquake.gold_daily_summary"


def test_one_failed_table_means_nothing_is_written(tmp_path):
    posts = all_tables_ok()
    posts[2] = {"statement_id": "bad", "status": {"state": "FAILED", "error": {"message": "table not found"}}}
    with pytest.raises(eg.ExportError, match="table not found"):
        eg.export_all(FakeSession(posts), HOST, "token", "wh1", "workspace.earthquake", tmp_path,
                      now=NOW, sleep=no_sleep)
    assert not any(tmp_path.iterdir())


def test_the_script_waits_while_a_statement_is_still_running(tmp_path):
    columns = [("n", "LONG")]
    posts = [{"statement_id": "p1", "status": {"state": "PENDING"}}]
    posts += [succeeded(columns, [["1"]], f"s{i}") for i in range(len(eg.TABLES))]
    gets = [{"statement_id": "p1", "status": {"state": "RUNNING"}},
            succeeded(columns, [["1"]], "p1")]
    waits = []
    eg.export_all(FakeSession(posts, gets), HOST, "token", "wh1", "workspace.earthquake", tmp_path,
                  now=NOW, sleep=waits.append)
    assert waits == [2, 2]


def test_a_bad_schema_name_is_refused_before_any_call(tmp_path):
    session = FakeSession([])
    with pytest.raises(eg.ExportError, match="catalog.schema"):
        eg.export_all(session, HOST, "token", "wh1", "workspace.earthquake; DROP TABLE x", tmp_path,
                      now=NOW, sleep=no_sleep)
    assert session.sql == []


def test_plain_http_host_is_refused(tmp_path):
    with pytest.raises(eg.ExportError, match="https"):
        eg.export_all(FakeSession([]), "http://dbc-test.cloud.databricks.com", "token", "wh1",
                      "workspace.earthquake", tmp_path, now=NOW, sleep=no_sleep)
