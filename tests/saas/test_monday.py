"""Monday.com incremental filtering and update windows."""

from typing import Any, cast

import dlt

from omniload.source.monday.helpers import in_incremental_range


class FakeMondayClient:
    instances = []

    def __init__(self, api_token):
        self.calls = []
        self.boards = [
            {"id": "1", "updated_at": "2024-01-01T00:00:00Z"},
            {"id": "2", "updated_at": "2024-02-15T00:00:00Z"},
        ]
        FakeMondayClient.instances.append(self)

    def get_boards(self):
        return iter(self.boards)

    def get_updates(self, **kwargs):
        self.calls.append(kwargs)
        yield {"id": "1", "updated_at": "2024-02-15T00:00:00Z"}


def test_in_incremental_range_filters_iso_timestamps():
    start = "2024-02-01T00:00:00Z"
    end = "2024-03-01T00:00:00Z"

    assert in_incremental_range(
        {"updated_at": "2024-02-15T00:00:00Z"}, "updated_at", start, end
    )
    assert not in_incremental_range(
        {"updated_at": "2024-01-15T00:00:00Z"}, "updated_at", start, end
    )
    assert not in_incremental_range(
        {"updated_at": "2024-03-15T00:00:00Z"}, "updated_at", start, end
    )
    assert in_incremental_range({"id": "1"}, "updated_at", start, end)


def test_boards_resource_applies_the_incremental_window(monkeypatch):
    import omniload.source.monday.adapter as adapter

    monkeypatch.setattr(adapter, "MondayClient", FakeMondayClient)
    source = adapter.monday_source(api_token="token", params=[])
    incremental = dlt.sources.incremental(
        "updated_at",
        initial_value="2024-02-01T00:00:00Z",
        end_value="2024-03-01T00:00:00Z",
    )

    boards = list(cast(Any, source.resources["boards"]._pipe.gen)(incremental))

    assert [board["id"] for board in boards] == ["2"]


def test_updates_resource_uses_the_incremental_window(monkeypatch):
    import omniload.source.monday.adapter as adapter

    FakeMondayClient.instances = []
    monkeypatch.setattr(adapter, "MondayClient", FakeMondayClient)
    source = adapter.monday_source(
        api_token="token", params=[], start_date="2024-01-01", end_date="2024-01-31"
    )
    incremental = dlt.sources.incremental(
        "updated_at",
        initial_value="2024-02-01T00:00:00Z",
        end_value="2024-02-29T00:00:00Z",
    )

    list(cast(Any, source.resources["updates"]._pipe.gen)(incremental))

    assert FakeMondayClient.instances[0].calls == [
        {"start_date": "2024-02-01", "end_date": "2024-02-29"}
    ]
