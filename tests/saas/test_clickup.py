"""ClickUp source: incremental bounds, and which lists and tasks a load covers."""

import inspect
import json
from dataclasses import dataclass, field
from urllib.parse import urlparse

import duckdb
import pendulum
import pytest
import requests
from requests.adapters import HTTPAdapter

from omniload import run_ingest
from omniload.source.clickup.adapter import clickup_source


def _tasks_incremental(source):
    return (
        inspect.signature(source.resources["tasks"]._pipe.gen)
        .parameters["date_updated"]
        .default
    )


def test_tasks_incremental_honours_interval_end():
    source = clickup_source(
        api_token="token",
        start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
        end_date=pendulum.datetime(2024, 2, 1, tz="UTC"),
    )

    assert _tasks_incremental(source).end_value == pendulum.datetime(
        2024, 2, 1, tz="UTC"
    )


def test_tasks_incremental_has_no_end_without_interval_end():
    source = clickup_source(
        api_token="token",
        start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    )

    assert _tasks_incremental(source).end_value is None


@dataclass
class FakeClickup:
    """One workspace, answering as the ClickUp v2 reference documents it.

    Only the last space has folders and lists, the others are empty.
    `/space/{id}/list` returns only the lists outside folders, `/space/{id}/folder`
    returns subfolders next to their parents, and only tasks know about pages.
    """

    spaces: list[str] = field(default_factory=lambda: ["space"])
    folderless: list[str] = field(default_factory=list)
    # Folder ID to the IDs of its lists.
    folders: dict[str, list[str]] = field(default_factory=dict)
    # Subfolder ID to the ID of its parent folder.
    parents: dict[str, str] = field(default_factory=dict)
    # Task ID to its list ID and last update.
    tasks: dict[str, tuple[str, str]] = field(default_factory=dict)
    requested: list[str] = field(default_factory=list)

    def send(self, request, **_kwargs) -> requests.Response:
        """Stand in for `HTTPAdapter.send`, below the retrying HTTP client."""
        url = urlparse(request.url)
        if url.hostname != "api.clickup.com":
            raise requests.ConnectionError(f"No network in this test: {url.hostname}")

        # Every reply here is complete, so asking twice is a pagination loop.
        assert url.path not in self.requested, f"Requested twice: {url.path}"
        self.requested.append(url.path)

        response = requests.Response()
        response.status_code = 200
        response.url = request.url
        response.request = request
        response._content = json.dumps(self.reply(url.path)).encode()
        return response

    def reply(self, path: str) -> dict:
        match path.removeprefix("/api/v2/").split("/"):
            case ["team"]:
                return {"teams": [{"id": "team"}]}
            case ["team", _, "space"]:
                return {"spaces": [{"id": space} for space in self.spaces]}
            case ["space", space, _] if space != self.spaces[-1]:
                return {"lists": [], "folders": []}
            case ["space", _, "list"]:
                return {"lists": [{"id": item} for item in self.folderless]}
            case ["space", _, "folder"]:
                return {
                    "folders": [
                        {"id": folder, "parent_folder": self.parents[folder]}
                        if folder in self.parents
                        else {"id": folder}
                        for folder in self.folders
                    ]
                }
            case ["folder", folder, "list"]:
                return {"lists": [{"id": item} for item in self.folders[folder]]}
            case ["list", list_id, "task"]:
                return {
                    "tasks": [
                        {
                            "id": task,
                            "date_updated": pendulum.from_format(
                                updated, "YYYY-MM-DD"
                            ).format("x"),
                        }
                        for task, (home, updated) in self.tasks.items()
                        if home == list_id
                    ],
                    "last_page": True,
                }
        raise AssertionError(f"Unexpected request: {path}")


@pytest.fixture
def load(monkeypatch, tmp_path):
    """Load a ClickUp table into DuckDB and return the IDs in the destination."""
    database = tmp_path / "destination.duckdb"

    def run(clickup: FakeClickup, table: str, **options) -> list[str]:
        monkeypatch.setattr(HTTPAdapter, "send", clickup.send)
        clickup.requested.clear()
        run_ingest(
            source_uri="clickup://?api_token=token",
            source_table=table,
            dest_uri=f"duckdb:///{database}",
            dest_table=f"clickup.{table}",
            **options,
        )
        with duckdb.connect(str(database)) as connection:
            rows = connection.execute(f"SELECT id FROM clickup.{table} ORDER BY id")
            return [row[0] for row in rows.fetchall()]

    return run


def test_lists_and_tasks_cover_folders(load):
    """Lists in folders and subfolders of every space load, and so do their tasks."""
    clickup = FakeClickup(
        spaces=["empty", "space"],
        folderless=["list-loose"],
        folders={"folder": ["list-folder"], "subfolder": ["list-subfolder"]},
        parents={"subfolder": "folder"},
        tasks={
            "task-folder": ("list-folder", "2024-01-01"),
            "task-loose": ("list-loose", "2024-01-02"),
            "task-subfolder": ("list-subfolder", "2024-01-03"),
        },
    )

    assert load(clickup, "lists") == ["list-folder", "list-loose", "list-subfolder"]
    assert "/api/v2/space/empty/folder" in clickup.requested
    assert load(clickup, "tasks") == ["task-folder", "task-loose", "task-subfolder"]


@pytest.mark.parametrize("location", ["spaces", "folderless", "folder", "folders"])
def test_full_reply_is_not_requested_again(load, location):
    """Spaces, folders, and lists have no pages, so 100 items are not a first page."""
    ids = [f"{number:03}" for number in range(100)]
    clickup, table = {
        "spaces": (FakeClickup(spaces=ids), "spaces"),
        "folderless": (FakeClickup(folderless=ids), "lists"),
        "folder": (FakeClickup(folders={"folder": ids}), "lists"),
        "folders": (FakeClickup(folders={item: [item] for item in ids}), "lists"),
    }[location]

    assert load(clickup, table) == ids


def test_tasks_backfill_of_a_list_that_appears_later(load):
    """An interval with both bounds loads older tasks and keeps the stored cursor."""
    clickup = FakeClickup(
        folderless=["list-loose"],
        tasks={
            "loose": ("list-loose", "2024-06-01"),
            "new": ("list-folder", "2024-07-01"),
            "old": ("list-folder", "2024-01-01"),
        },
    )
    assert load(clickup, "tasks") == ["loose"]

    clickup.folders = {"folder": ["list-folder"]}
    assert load(clickup, "tasks") == ["loose", "new"]

    interval = {
        "interval_start": pendulum.datetime(2020, 1, 1),
        "interval_end": pendulum.datetime(2024, 2, 1),
    }
    assert load(clickup, "tasks", **interval) == ["loose", "new", "old"]

    # The next load continues from "new", not from the end of the interval.
    clickup.tasks["before-cursor"] = ("list-folder", "2024-03-01")
    clickup.tasks["after-cursor"] = ("list-folder", "2024-08-01")
    assert load(clickup, "tasks") == ["after-cursor", "loose", "new", "old"]
