"""Elasticsearch destination: write dispositions and per-load-package replace state.

Mock-only lane: keep the factory, pipeline and destination plumbing, fake only the
Elasticsearch client and bulk helper.
"""

import json
import sqlite3

import pytest

pytest.importorskip("elasticsearch")

import omniload.target.elasticsearch.adapter as adapter  # noqa: E402
from omniload import ValidationError  # noqa: E402
from omniload.api import run_ingest  # noqa: E402
from omniload.target.elasticsearch.api import ElasticsearchDestination  # noqa: E402

ES_URI = "elasticsearch://localhost:9200?secure=false"


class FakeIndices:
    def __init__(self) -> None:
        self.deleted = []

    def exists(self, index: str) -> bool:
        return True

    def delete(self, index: str) -> None:
        self.deleted.append(index)


class FakeClient:
    instances: list["FakeClient"] = []

    def __init__(self, **kwargs) -> None:
        self.indices = FakeIndices()
        self.docs = []
        FakeClient.instances.append(self)


@pytest.fixture
def elasticsearch(monkeypatch):
    def bulk(client, actions, request_timeout=60):
        client.docs.extend(actions)
        return len(client.docs), []

    FakeClient.instances = []
    adapter._standalone_replaced_indices.clear()
    monkeypatch.setattr(adapter, "Elasticsearch", FakeClient)
    monkeypatch.setattr(adapter, "bulk", bulk)
    return FakeClient.instances


def _use_load_package_state(monkeypatch, state):
    """Point the sink's dlt state access at a plain dict for direct calls.

    Returns the states committed after each delete, serialised the way dlt
    persists them.
    """
    commits = []

    def commit():
        commits.append(json.loads(json.dumps(state)))

    monkeypatch.setattr(adapter, "destination_state", lambda: state)
    monkeypatch.setattr(adapter, "commit_load_package_state", commit)
    return commits


def _insert(items, table):
    destination = adapter.elasticsearch_insert(connection_string=ES_URI)
    insert = destination.config_params["destination_callable"]
    insert(items, table, ES_URI)


def _table(write_disposition, columns=None):
    return {
        "name": "people",
        "write_disposition": write_disposition,
        "columns": columns or {},
    }


def test_replace_deletes_the_index_once_per_load_package(elasticsearch, monkeypatch):
    commits = _use_load_package_state(monkeypatch, {})
    table = _table("replace")

    _insert([{"id": 1}, {"id": 2}], table)
    _insert([{"id": 3}], table)

    assert [client.indices.deleted for client in elasticsearch] == [["people"], []]
    # The cleared index is committed immediately after the one delete.
    assert len(commits) == 1


def test_replace_deletes_the_index_again_in_a_new_load_package(
    elasticsearch, monkeypatch
):
    _use_load_package_state(monkeypatch, {})
    _insert([{"id": 1}], _table("replace"))

    _use_load_package_state(monkeypatch, {})
    _insert([{"id": 2}], _table("replace"))

    assert [client.indices.deleted for client in elasticsearch] == [
        ["people"],
        ["people"],
    ]


def test_replace_remembers_the_index_cleared_by_a_resumed_load_package(
    elasticsearch, monkeypatch
):
    state = {}
    commits = _use_load_package_state(monkeypatch, state)
    _insert([{"id": 1}], _table("replace"))
    assert len(commits) == 1

    # A resumed load package reads back the state the first job committed.
    resumed_state = json.loads(json.dumps(state))
    _use_load_package_state(monkeypatch, resumed_state)
    _insert([{"id": 2}], _table("replace"))

    assert [client.indices.deleted for client in elasticsearch] == [["people"], []]
    assert resumed_state[adapter._REPLACED_STATE_KEY] == {"people": True}


def test_append_does_not_delete_the_index(elasticsearch, monkeypatch):
    _use_load_package_state(monkeypatch, {})
    _insert([{"id": 1}], _table("append"))

    assert elasticsearch[0].indices.deleted == []
    assert len(elasticsearch[0].docs) == 1


def test_unknown_write_disposition_fails(elasticsearch, monkeypatch):
    _use_load_package_state(monkeypatch, {})

    with pytest.raises(ValueError, match="Unsupported write disposition"):
        _insert([{"id": 1}], _table("skip"))


def test_merge_is_not_supported_and_is_refused_before_loading(tmp_path):
    assert ElasticsearchDestination().supports_merge() is False

    source_db = tmp_path / "source.db"
    with sqlite3.connect(source_db) as conn:
        conn.execute("CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT)")
        conn.execute("INSERT INTO people VALUES (1, 'Alice')")

    with pytest.raises(
        ValidationError, match="cannot load with a merge write disposition"
    ):
        run_ingest(
            source_uri=f"sqlite:///{source_db}",
            source_table="main.people",
            dest_uri=ES_URI,
            dest_table="people",
            incremental_strategy="merge",
            dry_run=True,
        )


def test_full_refresh_is_refused_in_favour_of_replace(tmp_path):
    refusal = ElasticsearchDestination().full_refresh_refusal()
    assert "--full-refresh" in refusal
    assert "--incremental-strategy replace" in refusal

    source = tmp_path / "people.csv"
    source.write_text("id,name\n1,Alice\n")
    with pytest.raises(ValidationError, match="incremental-strategy replace"):
        run_ingest(
            source_uri=f"csv://{source}",
            source_table="people",
            dest_uri=ES_URI,
            dest_table="people",
            full_refresh=True,
            dry_run=True,
        )


def test_two_run_ingest_calls_each_replace_the_index(
    tmp_path, elasticsearch, monkeypatch
):
    source = tmp_path / "people.csv"
    source.write_text("id,name\n1,Alice\n2,Bob\n")

    for _ in range(2):
        run_ingest(
            source_uri=f"csv://{source}",
            source_table="people",
            dest_uri=ES_URI,
            dest_table="people",
            incremental_strategy="replace",
            pipelines_dir=str(tmp_path / "pipelines"),
            progress="log",
        )

    assert sum(len(client.indices.deleted) for client in elasticsearch) == 2
