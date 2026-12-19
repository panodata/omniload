"""Monday.com incremental filtering and update windows through dlt."""

from datetime import datetime

import dlt
import pytest

import omniload.source.monday.adapter as monday_adapter
from omniload.error import ValidationError
from omniload.source.monday.api import MondaySource
from omniload.source.monday.helpers import MondayClient


class FakeMondayClient:
    boards: list[dict] = []
    updates: list[dict] = []
    instances: list["FakeMondayClient"] = []

    def __init__(self, api_token):
        self.boards = list(type(self).boards)
        self.updates = list(type(self).updates)
        self.calls: list[dict] = []
        FakeMondayClient.instances.append(self)

    def get_boards(self):
        yield from self.boards

    def get_updates(self, **kwargs):
        self.calls.append(kwargs)
        yield from self.updates


def _monday_pipeline(tmp_path):
    return dlt.pipeline(
        pipeline_name="monday_interval",
        destination=dlt.destinations.duckdb(str(tmp_path / "monday.duckdb")),
        pipelines_dir=str(tmp_path),
        dataset_name="data",
    )


def _run_monday(tmp_path, monkeypatch, resource, **source_kwargs):
    FakeMondayClient.instances = []
    monkeypatch.setattr(monday_adapter, "MondayClient", FakeMondayClient)
    source = monday_adapter.monday_source(
        api_token="token", params=[], **source_kwargs
    ).with_resources(resource)
    pipeline = _monday_pipeline(tmp_path)
    info = pipeline.run(source)
    assert not info.has_failed_jobs
    with pipeline.sql_client() as client:
        rows = client.execute_sql(f"select * from {resource}")
    return pipeline, rows


def test_boards_honour_interval_with_newest_rows_first(tmp_path, monkeypatch):
    FakeMondayClient.boards = [
        {"id": "3", "updated_at": "2024-02-20T00:00:00Z"},
        {"id": "2", "updated_at": "2024-02-10T00:00:00Z"},
        {"id": "1", "updated_at": "2024-01-15T00:00:00Z"},
        {"id": "4", "updated_at": "2024-03-01T00:00:00Z"},
    ]

    _, rows = _run_monday(
        tmp_path,
        monkeypatch,
        "boards",
        start_date="2024-02-01",
        end_date="2024-02-29",
    )

    assert sorted(row[0] for row in rows) == ["2", "3"]


def test_boards_merge_two_runs_does_not_drop_rows(tmp_path, monkeypatch):
    FakeMondayClient.boards = [
        {"id": "2", "name": "february", "updated_at": "2024-02-10T00:00:00Z"},
        {"id": "1", "name": "january", "updated_at": "2024-01-15T00:00:00Z"},
    ]
    pipeline, rows = _run_monday(
        tmp_path,
        monkeypatch,
        "boards",
        start_date="2024-01-01",
        end_date="2024-02-29",
    )
    assert sorted((row[0], row[1]) for row in rows) == [
        ("1", "january"),
        ("2", "february"),
    ]

    FakeMondayClient.boards = [
        {"id": "3", "name": "april", "updated_at": "2024-04-01T00:00:00Z"},
        {"id": "2", "name": "march-update", "updated_at": "2024-03-10T00:00:00Z"},
        {"id": "1", "name": "january", "updated_at": "2024-01-15T00:00:00Z"},
    ]
    monkeypatch.setattr(monday_adapter, "MondayClient", FakeMondayClient)
    source = monday_adapter.monday_source(
        api_token="token",
        params=[],
        start_date="2024-01-01",
        end_date="2024-04-30",
    ).with_resources("boards")
    info = pipeline.run(source)
    assert not info.has_failed_jobs
    with pipeline.sql_client() as client:
        rows = client.execute_sql("select id, name from boards order by id")
    assert [(row[0], row[1]) for row in rows] == [
        ("1", "january"),
        ("2", "march-update"),
        ("3", "april"),
    ]


def test_updates_merge_two_runs_keeps_edited_older_updates(tmp_path, monkeypatch):
    FakeMondayClient.updates = [
        {
            "id": "2",
            "body": "second",
            "created_at": "2024-02-15T00:00:00Z",
            "updated_at": "2024-02-20T00:00:00Z",
        },
        {
            "id": "1",
            "body": "first",
            "created_at": "2024-01-01T00:00:00Z",
            "updated_at": "2024-02-10T00:00:00Z",
        },
    ]
    pipeline, rows = _run_monday(
        tmp_path,
        monkeypatch,
        "updates",
        start_date="2024-02-01",
        end_date="2024-02-29",
    )
    assert sorted((row[0], row[1]) for row in rows) == [
        ("1", "first"),
        ("2", "second"),
    ]
    assert FakeMondayClient.instances[0].calls == [{}]

    FakeMondayClient.updates = [
        {
            "id": "3",
            "body": "third",
            "created_at": "2024-02-16T00:00:00Z",
            "updated_at": "2024-02-28T00:00:00Z",
        },
        {
            "id": "1",
            "body": "first-edited",
            "created_at": "2024-01-01T00:00:00Z",
            "updated_at": "2024-02-25T00:00:00Z",
        },
        {
            "id": "2",
            "body": "second",
            "created_at": "2024-02-15T00:00:00Z",
            "updated_at": "2024-02-20T00:00:00Z",
        },
    ]
    monkeypatch.setattr(monday_adapter, "MondayClient", FakeMondayClient)
    source = monday_adapter.monday_source(
        api_token="token",
        params=[],
        start_date="2024-02-01",
        end_date="2024-02-29",
    ).with_resources("updates")
    info = pipeline.run(source)
    assert not info.has_failed_jobs
    with pipeline.sql_client() as client:
        rows = client.execute_sql("select id, body from updates order by id")
    assert [(row[0], row[1]) for row in rows] == [
        ("1", "first-edited"),
        ("2", "second"),
        ("3", "third"),
    ]
    assert FakeMondayClient.instances[-1].calls == [{}]


def test_updates_client_paginates():
    client = MondayClient.__new__(MondayClient)
    calls = []

    def fake_execute(query, variables=None):
        calls.append(dict(variables or {}))
        page = (variables or {}).get("page")
        if page == 1:
            return {"updates": [{"id": "1", "updated_at": "2024-02-01T00:00:00Z"}]}
        if page == 2:
            return {"updates": [{"id": "2", "updated_at": "2024-02-02T00:00:00Z"}]}
        return {"updates": []}

    client._execute_query = fake_execute
    rows = list(client.get_updates(limit=1))
    assert [row["id"] for row in rows] == ["1", "2"]
    assert calls == [
        {"limit": 1, "page": 1},
        {"limit": 1, "page": 2},
        {"limit": 1, "page": 3},
    ]


def test_replace_table_refuses_interval():
    with pytest.raises(ValidationError, match="does not support"):
        MondaySource().dlt_source(
            "monday://?api_token=token",
            "account",
            interval_start=datetime(2024, 2, 1),
        )


@pytest.mark.parametrize("resource", ["boards", "updates"])
def test_end_only_interval_loads_up_to_end(tmp_path, monkeypatch, resource):
    rows = [
        {"id": "1", "updated_at": "2024-01-15T00:00:00Z"},
        {"id": "2", "updated_at": "2024-02-15T00:00:00Z"},
        {"id": "3", "updated_at": "2024-03-15T00:00:00Z"},
    ]
    FakeMondayClient.boards = rows
    FakeMondayClient.updates = rows

    _, loaded = _run_monday(
        tmp_path,
        monkeypatch,
        resource,
        end_date="2024-02-29",
    )

    assert sorted(row[0] for row in loaded) == ["1", "2"]
