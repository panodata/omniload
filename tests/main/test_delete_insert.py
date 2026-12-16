"""`delete+insert` must not assume every resource carries an incremental."""

import dlt
import duckdb

from omniload import run_ingest
from omniload.core.factory import SourceDestinationFactory


class _SourceWithoutIncremental:
    def handles_incrementality(self) -> bool:
        return False

    def dlt_source(self, uri, table, **kwargs):
        @dlt.resource(name="rows")
        def rows():
            yield [{"id": 1, "part": "a"}, {"id": 2, "part": "b"}]

        return rows()


class _SourceWithOwnIncremental:
    """A source that owns its disposition and exposes a resource incremental."""

    def __init__(self):
        self.resource = None

    def handles_incrementality(self) -> bool:
        return True

    def dlt_source(self, uri, table, **kwargs):
        @dlt.resource(name="rows", primary_key="id", write_disposition="merge")
        def rows(
            updated_at=dlt.sources.incremental("id", primary_key="id"),  # noqa: B008
        ):
            yield [{"id": 1}, {"id": 2}]

        self.resource = rows
        return rows()


def _run(tmp_path, monkeypatch, source, **kwargs):
    destination = tmp_path / "warehouse.duckdb"
    monkeypatch.setattr(SourceDestinationFactory, "get_source", lambda self: source)
    return run_ingest(
        source_uri="file://placeholder.csv",
        dest_uri=f"duckdb:///{destination}",
        source_table="rows",
        dest_table="main.rows",
        pipelines_dir=str(tmp_path / "pipelines"),
        progress="log",
        **kwargs,
    )


def test_delete_insert_skips_resources_without_an_incremental(tmp_path, monkeypatch):
    _run(
        tmp_path,
        monkeypatch,
        _SourceWithoutIncremental(),
        incremental_strategy="delete+insert",
        incremental_key="id",
    )

    with duckdb.connect(str(tmp_path / "warehouse.duckdb"), read_only=True) as con:
        rows = con.execute("SELECT id, part FROM main.rows ORDER BY id").fetchall()
    assert rows == [(1, "a"), (2, "b")]


def test_suppressed_delete_insert_leaves_the_resource_incremental_alone(
    tmp_path, monkeypatch
):
    source = _SourceWithOwnIncremental()
    _run(
        tmp_path,
        monkeypatch,
        source,
        incremental_strategy="delete+insert",
    )

    assert source.resource is not None
    assert source.resource.incremental is not None
    assert source.resource.incremental.primary_key == "id"
