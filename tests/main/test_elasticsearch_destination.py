"""Elasticsearch destination: write dispositions and per-run replace state.

Mock-only lane: keep the factory, pipeline and destination plumbing, fake only the
Elasticsearch client and bulk helper.
"""

import pytest

pytest.importorskip("elasticsearch")

import omniload.target.elasticsearch.adapter as adapter  # noqa: E402
from omniload.api import run_ingest  # noqa: E402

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
    adapter._cleared_indices.cache_clear()
    monkeypatch.setattr(adapter, "Elasticsearch", FakeClient)
    monkeypatch.setattr(adapter, "bulk", bulk)
    return FakeClient.instances


def _insert(monkeypatch, items, table, scope):
    monkeypatch.setattr(adapter, "_load_scope", lambda: scope)
    destination = adapter.elasticsearch_insert(connection_string=ES_URI)
    insert = destination.config_params["destination_callable"]
    insert(items, table, ES_URI)


def _table(write_disposition, columns=None):
    return {
        "name": "people",
        "write_disposition": write_disposition,
        "columns": columns or {},
    }


def test_replace_deletes_the_index_once_per_load(elasticsearch, monkeypatch):
    table = _table("replace")

    _insert(monkeypatch, [{"id": 1}, {"id": 2}], table, scope="load-1")
    _insert(monkeypatch, [{"id": 3}], table, scope="load-1")

    assert [client.indices.deleted for client in elasticsearch] == [["people"], []]

    _insert(monkeypatch, [{"id": 4}], table, scope="load-2")

    assert elasticsearch[-1].indices.deleted == ["people"]


def test_append_does_not_delete_the_index(elasticsearch, monkeypatch):
    _insert(monkeypatch, [{"id": 1}], _table("append"), scope="load-1")

    assert elasticsearch[0].indices.deleted == []
    assert len(elasticsearch[0].docs) == 1


def test_merge_indexes_documents_by_primary_key(elasticsearch, monkeypatch):
    table = _table(
        "merge",
        columns={
            "id": {"primary_key": True},
            "ts": {"primary_key": True},
            "name": {"data_type": "text"},
        },
    )

    _insert(
        monkeypatch,
        [{"id": 1, "ts": "a", "name": "Alice"}],
        table,
        scope="load-1",
    )

    assert elasticsearch[0].indices.deleted == []
    assert elasticsearch[0].docs == [
        {
            "_index": "people",
            "_id": '[1,"a"]',
            "_source": {"id": 1, "ts": "a", "name": "Alice"},
        }
    ]


def test_merge_without_a_primary_key_fails(elasticsearch, monkeypatch):
    with pytest.raises(ValueError, match="require a primary key"):
        _insert(monkeypatch, [{"id": 1}], _table("merge"), scope="load-1")


def test_unknown_write_disposition_fails(elasticsearch, monkeypatch):
    with pytest.raises(ValueError, match="Unsupported write disposition"):
        _insert(monkeypatch, [{"id": 1}], _table("skip"), scope="load-1")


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
