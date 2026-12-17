"""`delete+insert` must not assume every resource carries an incremental, and must
not silently append when it has no key to merge on."""

import sqlite3

import dlt
import duckdb
import pytest
from dlt.extract.exceptions import DataItemRequiredForDynamicTableHints

from omniload import ValidationError, run_ingest
from omniload.api import _has_table_key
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
        self.captured = {}

    def handles_incrementality(self) -> bool:
        return True

    def dlt_source(self, uri, table, **kwargs):
        captured = self.captured

        @dlt.resource(name="rows", primary_key="id", write_disposition="merge")
        def rows():
            # Capture the incremental that actually drives extraction. It is attached
            # as a step rather than as a generator argument because dlt re-applies a
            # resource's primary key over a wrapper's hint-based update, which hides
            # the very mutation this test is about.
            captured["incremental"] = dlt.current.resource().incremental
            yield [{"id": 1}, {"id": 2}]

        return rows().add_step(dlt.sources.incremental("id", primary_key="id"))


class _SourceWithPrimaryKey:
    def handles_incrementality(self) -> bool:
        return False

    def dlt_source(self, uri, table, **kwargs):
        @dlt.resource(name="rows", primary_key="id")
        def rows():
            yield [{"id": 1, "part": "a"}, {"id": 2, "part": "b"}]

        return rows()


class _SourceWithMergeKey:
    def handles_incrementality(self) -> bool:
        return False

    def dlt_source(self, uri, table, **kwargs):
        @dlt.resource(name="rows", merge_key="id")
        def rows():
            yield [{"id": 1, "part": "a"}, {"id": 2, "part": "b"}]

        return rows()


class _DynamicHintsResource:
    def __init__(self, hints):
        self._hints = hints

    def compute_table_schema(self):
        raise DataItemRequiredForDynamicTableHints("rows", "columns")


class _SourceWithMixedKeys:
    def handles_incrementality(self) -> bool:
        return False

    def dlt_source(self, uri, table, **kwargs):
        @dlt.resource(name="keyed", primary_key="id")
        def keyed():
            yield [{"id": 1}]

        @dlt.resource(name="unkeyed")
        def unkeyed():
            yield [{"id": 2}]

        @dlt.source
        def both():
            return keyed(), unkeyed()

        return both()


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


def _warehouse_rows(tmp_path):
    with duckdb.connect(str(tmp_path / "warehouse.duckdb"), read_only=True) as con:
        return con.execute("SELECT id, part FROM main.rows ORDER BY id").fetchall()


def test_delete_insert_skips_resources_without_an_incremental(tmp_path, monkeypatch):
    _run(
        tmp_path,
        monkeypatch,
        _SourceWithoutIncremental(),
        incremental_strategy="delete+insert",
        incremental_key="id",
    )

    assert _warehouse_rows(tmp_path) == [(1, "a"), (2, "b")]


def test_dynamic_hints_use_only_the_known_keys():
    assert not _has_table_key(_DynamicHintsResource({}))
    assert _has_table_key(_DynamicHintsResource({"primary_key": "id"}))
    assert _has_table_key(_DynamicHintsResource({"merge_key": "id"}))


def test_delete_insert_refuses_a_mixed_source_with_an_unkeyed_table(
    tmp_path, monkeypatch
):
    with pytest.raises(
        ValidationError,
        match="'delete\\+insert' needs a primary or merge key",
    ):
        _run(
            tmp_path,
            monkeypatch,
            _SourceWithMixedKeys(),
            incremental_strategy="delete+insert",
        )


def test_delete_insert_without_any_key_is_refused(tmp_path, monkeypatch):
    """Without a primary or merge key dlt downgrades the merge to an append, which
    reloads the same rows on every run instead of replacing them."""
    with pytest.raises(
        ValidationError,
        match="'delete\\+insert' needs a primary or merge key",
    ):
        _run(
            tmp_path,
            monkeypatch,
            _SourceWithoutIncremental(),
            incremental_strategy="delete+insert",
        )


def test_delete_insert_runs_with_a_resource_primary_key(tmp_path, monkeypatch):
    """A resource that declares a primary key needs no CLI key, and the run replaces
    those records rather than appending a second copy."""
    source = _SourceWithPrimaryKey()
    for _ in range(2):
        _run(
            tmp_path,
            monkeypatch,
            source,
            incremental_strategy="delete+insert",
        )

    assert _warehouse_rows(tmp_path) == [(1, "a"), (2, "b")]


def test_delete_insert_runs_with_a_resource_merge_key(tmp_path, monkeypatch):
    """A resource that declares a merge key needs no CLI key either."""
    for _ in range(2):
        _run(
            tmp_path,
            monkeypatch,
            _SourceWithMergeKey(),
            incremental_strategy="delete+insert",
        )

    assert _warehouse_rows(tmp_path) == [(1, "a"), (2, "b")]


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

    assert source.captured["incremental"].primary_key == "id"


def _make_sqlite(path, *, keyed):
    conn = sqlite3.connect(str(path))
    try:
        key = " PRIMARY KEY" if keyed else ""
        conn.execute("DROP TABLE IF EXISTS people")
        conn.execute(f"CREATE TABLE people (id INTEGER{key}, part TEXT)")
        conn.executemany(
            "INSERT INTO people VALUES (?, ?)",
            [(1, "a"), (2, "b"), (3, "c")],
        )
        conn.commit()
    finally:
        conn.close()


def _run_sql(tmp_path, *, keyed, **kwargs):
    _make_sqlite(tmp_path / "source.db", keyed=keyed)
    return run_ingest(
        source_uri=f"sqlite:///{tmp_path / 'source.db'}",
        dest_uri=f"duckdb:///{tmp_path / 'sql-warehouse.duckdb'}",
        source_table="main.people",
        dest_table="out.people",
        pipelines_dir=str(tmp_path / "pipelines"),
        progress="log",
        **kwargs,
    )


def _sql_warehouse_ids(tmp_path):
    with duckdb.connect(str(tmp_path / "sql-warehouse.duckdb"), read_only=True) as con:
        return [
            row[0]
            for row in con.execute("SELECT id FROM out.people ORDER BY id").fetchall()
        ]


def test_delete_insert_takes_a_reflected_primary_key(tmp_path):
    """A SQL table's declared key is reflected onto the resource, so delete+insert
    needs no CLI key for it and a second run replaces rather than appends."""
    for _ in range(2):
        _run_sql(tmp_path, keyed=True, incremental_strategy="delete+insert")

    assert _sql_warehouse_ids(tmp_path) == [1, 2, 3]


def test_delete_insert_refuses_a_sql_table_without_a_key(tmp_path):
    with pytest.raises(
        ValidationError,
        match="'delete\\+insert' needs a primary or merge key",
    ):
        _run_sql(tmp_path, keyed=False, incremental_strategy="delete+insert")
