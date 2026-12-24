"""Additional validation and transform branches in the ingest API."""

from datetime import date, datetime, timezone
from typing import Any, cast

import dlt
import duckdb
import pyarrow as pa
import pytest
from dlt.extract import Incremental
from dlt.extract.exceptions import DataItemRequiredForDynamicTableHints

from omniload import ValidationError, run_ingest
from omniload.api import _merge_key_is_primary_key
from omniload.core.factory import SourceDestinationFactory
from omniload.source.mongodb.api import MongoDbSource
from omniload.target.athena import AthenaDestination
from omniload.target.clickhouse import ClickhouseDestination
from omniload.target.sqlite import SqliteDestination


class _RowsSource:
    def __init__(self, rows, table="events"):
        self.rows = rows
        self.table = table
        self.captured: dict = {}

    def handles_incrementality(self):
        return False

    def dlt_source(self, uri, table, **kwargs):
        self.captured = kwargs
        rows = list(self.rows)

        @dlt.resource(name=self.table)
        def events():
            yield from rows

        return events()


class _RaisingSource:
    def handles_incrementality(self):
        return False

    def dlt_source(self, uri, table, **kwargs):
        raise ValidationError("source rejected the request")


class _DeclaredMergeSource:
    def __init__(self, equals_primary_key=True):
        self.equals_primary_key = equals_primary_key

    def handles_incrementality(self):
        return False

    def declared_merge_key_resource(self, uri, table):
        return "events"

    def merge_key_equals_primary_key(self, uri, table):
        return self.equals_primary_key

    def dlt_source(self, uri, table, **kwargs):
        raise AssertionError("the source must not be built in a dry run")


class _DuckDbDestination:
    def __init__(self, path):
        self.path = path

    def dlt_dest(self, uri, **kwargs):
        return dlt.destinations.duckdb(str(self.path))

    def dlt_run_params(self, uri, table, **kwargs):
        return {"dataset_name": "out", "table_name": "events"}

    def post_load(self):
        pass


class _ArrowRowsSource:
    def handles_incrementality(self):
        return False

    def dlt_source(self, uri, table, **kwargs):
        table_data = pa.table({"id": [1, 2]})

        @dlt.resource(name="events")
        def events():
            yield table_data

        return events()


def _duckdb_uri(tmp_path, name="warehouse.duckdb"):
    return f"duckdb:///{tmp_path / name}"


def test_merge_key_is_primary_key_is_false_for_dynamic_hints():
    class Resource:
        def compute_table_schema(self):
            raise DataItemRequiredForDynamicTableHints("events", "columns")

    assert _merge_key_is_primary_key(Resource()) is False


def test_notifier_preparing_nothing_falls_through(monkeypatch):
    from omniload.util.notify import Notifier

    sentinel = object()
    monkeypatch.setattr(Notifier, "prepare", classmethod(lambda cls, request: None))
    monkeypatch.setattr(
        "omniload.api._run_ingest_in_pipelines_dir", lambda request: sentinel
    )

    result = run_ingest(
        source_uri="csv://in.csv",
        dest_uri="duckdb:///out.db",
        notify=["json://127.0.0.1/"],
    )

    assert result is sentinel


def test_refuse_run_options_reraises_destination_validation_error(
    tmp_path, monkeypatch
):
    def fail(self):
        raise ValidationError("destination refused")

    monkeypatch.setattr(SourceDestinationFactory, "get_destination", fail)

    with pytest.raises(ValidationError, match="destination refused"):
        run_ingest(
            source_uri="csv://in.csv",
            dest_uri="duckdb:///out.db",
            source_table="people",
            dest_table="out.people",
            pipelines_dir=str(tmp_path / "pipelines"),
        )


def test_remote_turso_source_runs_from_a_staged_replica(tmp_path, monkeypatch):
    source_db = tmp_path / "source.db"
    import sqlite3

    with sqlite3.connect(source_db) as connection:
        connection.execute("CREATE TABLE people (id INTEGER)")
        connection.execute("INSERT INTO people VALUES (1)")
    from contextlib import contextmanager

    @contextmanager
    def stage(target, *, staging_root=None):
        yield f"sqlite:///{source_db}"

    import omniload.util.turso as turso_util

    monkeypatch.setattr(turso_util, "stage_turso_replica", stage)

    run_ingest(
        source_uri="turso://host?tls=false&auth_token=secret",
        dest_uri=_duckdb_uri(tmp_path),
        source_table="main.people",
        dest_table="out.people",
        progress="log",
    )

    with duckdb.connect(str(tmp_path / "warehouse.duckdb")) as connection:
        assert connection.sql("SELECT id FROM out.people").fetchall() == [(1,)]


def test_parse_columns_rejects_an_unknown_type(tmp_path):
    with pytest.raises(ValidationError, match="Column type 'nope' is not supported"):
        run_ingest(
            source_uri="file://in.csv",
            dest_uri=_duckdb_uri(tmp_path),
            source_table="people",
            dest_table="out.people",
            columns=["id:nope"],
            dry_run=True,
        )


def test_sql_exclude_columns_are_split_and_stripped(tmp_path, monkeypatch):
    source = _RowsSource([{"id": 1}])
    monkeypatch.setattr(SourceDestinationFactory, "get_source", lambda self: source)

    run_ingest(
        source_uri="file://placeholder.csv",
        dest_uri=_duckdb_uri(tmp_path),
        source_table="events",
        dest_table="out.events",
        sql_exclude_columns=[" a, b "],
        progress="log",
    )

    assert source.captured["sql_exclude_columns"] == ["a", "b"]


def test_bigdecimal_column_type_is_accepted(tmp_path, monkeypatch):
    from decimal import Decimal

    source = _RowsSource([{"id": 1, "amount": Decimal("1.5")}])
    monkeypatch.setattr(SourceDestinationFactory, "get_source", lambda self: source)

    info = run_ingest(
        source_uri="file://placeholder.csv",
        dest_uri=f"sqlite:///{tmp_path / 'warehouse.db'}",
        source_table="events",
        dest_table="events",
        columns=["amount:bigdecimal"],
        progress="log",
    )

    assert info is not None
    pipeline = cast(Any, info.pipeline)
    columns = pipeline.default_schema.tables["events"]["columns"]
    assert columns["amount"]["data_type"] == "decimal"
    assert columns["amount"]["precision"] == 76
    assert columns["amount"]["scale"] == 38


def test_spinner_progress_is_accepted(tmp_path, monkeypatch):
    from omniload.util.spinner import SpinnerCollector

    created = []

    class RecordingSpinner(SpinnerCollector):
        def __init__(self):
            created.append(self)
            super().__init__()

    monkeypatch.setattr("omniload.util.spinner.SpinnerCollector", RecordingSpinner)

    assert (
        run_ingest(
            source_uri="sqlite:///placeholder.db",
            dest_uri=_duckdb_uri(tmp_path),
            source_table="main.people",
            dest_table="out.people",
            progress="spinner",
            dry_run=True,
        )
        is None
    )
    assert len(created) == 1


def test_factory_validation_error_is_reraised(tmp_path, monkeypatch):
    def fail(self):
        raise ValidationError("bad source")

    monkeypatch.setattr(SourceDestinationFactory, "get_source", fail)

    with pytest.raises(ValidationError, match="bad source"):
        run_ingest(
            source_uri="file://in.csv",
            dest_uri=_duckdb_uri(tmp_path),
            source_table="people",
            dest_table="out.people",
            dry_run=True,
        )


def test_destination_validation_error_is_reraised(tmp_path, monkeypatch):
    class Destination:
        def dlt_dest(self, uri, **kwargs):
            raise ValidationError("bad destination")

    monkeypatch.setattr(
        SourceDestinationFactory, "get_destination", lambda self: Destination()
    )

    with pytest.raises(ValidationError, match="bad destination"):
        run_ingest(
            source_uri="file://in.csv",
            dest_uri=_duckdb_uri(tmp_path),
            source_table="people",
            dest_table="out.people",
            dry_run=True,
        )


def test_partition_and_cluster_columns_become_hints(tmp_path, monkeypatch):
    class HintSource:
        columns: dict = {}

        def handles_incrementality(self):
            return False

        def dlt_source(self, uri, table, **kwargs):
            source = self

            @dlt.resource(name="events")
            def events():
                source.columns = dlt.current.resource().compute_table_schema()[
                    "columns"
                ]
                yield {"id": 1, "day": "2026-01-01", "region": "eu"}

            return events()

    source = HintSource()
    monkeypatch.setattr(SourceDestinationFactory, "get_source", lambda self: source)

    run_ingest(
        source_uri="file://placeholder.csv",
        dest_uri=_duckdb_uri(tmp_path),
        source_table="events",
        dest_table="out.events",
        partition_by="day",
        cluster_by="region",
        progress="log",
    )

    assert source.columns["day"]["partition"] is True
    assert source.columns["region"]["cluster"] is True


def test_batch_reshape_accepts_a_mongodb_source(tmp_path):
    pytest.importorskip("macropipe")
    pytest.importorskip("polars")

    assert (
        run_ingest(
            source_uri="mongodb://localhost:27017",
            dest_uri=_duckdb_uri(tmp_path),
            source_table="mydb.events",
            dest_table="out.events",
            reshape="polars:select:_id",
            dry_run=True,
        )
        is None
    )


def test_declared_merge_key_for_a_non_merge_disposition_is_ignored(
    tmp_path, monkeypatch
):
    class UpsertOnlyDestination(SqliteDestination):
        def dlt_dest(self, uri, **kwargs):
            resolved = super().dlt_dest(uri, **kwargs)
            resolved.caps_params.update(supported_merge_strategies=["upsert"])
            return resolved

    destination = UpsertOnlyDestination()
    monkeypatch.setattr(
        SourceDestinationFactory,
        "get_destination",
        lambda self: destination,
    )
    monkeypatch.setattr(
        SourceDestinationFactory,
        "get_source",
        lambda self: _DeclaredMergeSource(equals_primary_key=False),
    )

    assert (
        run_ingest(
            source_uri="file://placeholder.csv",
            dest_uri=f"sqlite:///{tmp_path / 'out.db'}",
            source_table="events",
            dest_table="events",
            incremental_strategy="append",
            dry_run=True,
        )
        is None
    )


def test_declared_merge_key_equal_to_primary_key_is_accepted_for_replacing_sink(
    tmp_path, monkeypatch
):
    class Destination(SqliteDestination):
        def replaces_by_primary_key(self):
            return True

    destination = Destination()
    original = destination.dlt_dest

    def dlt_dest(uri, **kwargs):
        resolved = original(uri, **kwargs)
        resolved.caps_params.update(supported_merge_strategies=[])
        return resolved

    monkeypatch.setattr(destination, "dlt_dest", dlt_dest)
    monkeypatch.setattr(
        SourceDestinationFactory, "get_destination", lambda self: destination
    )
    monkeypatch.setattr(
        SourceDestinationFactory,
        "get_source",
        lambda self: _DeclaredMergeSource(),
    )

    assert (
        run_ingest(
            source_uri="file://placeholder.csv",
            dest_uri=f"sqlite:///{tmp_path / 'out.db'}",
            source_table="events",
            dest_table="events",
            incremental_strategy="none",
            dry_run=True,
        )
        is None
    )


def test_date_incremental_bounds_are_converted_to_dates(tmp_path, monkeypatch):
    source = _RowsSource([{"id": 1, "day": date(2026, 1, 1)}])
    monkeypatch.setattr(SourceDestinationFactory, "get_source", lambda self: source)

    run_ingest(
        source_uri="file://placeholder.csv",
        dest_uri=_duckdb_uri(tmp_path),
        source_table="events",
        dest_table="out.events",
        columns=["day:date"],
        incremental_key="day",
        interval_start=datetime(2026, 1, 1, 12, 30),
        interval_end=datetime(2026, 1, 2, 12, 30),
        progress="log",
    )

    assert source.captured["interval_start"] == date(2026, 1, 1)
    assert source.captured["interval_end"] == date(2026, 1, 2)


def test_spanner_defaults_to_sqlalchemy_and_maps_rows(tmp_path, monkeypatch):
    from google.cloud.spanner_v1.data_types import JsonObject

    source = _RowsSource([{"id": 1, "tags": JsonObject([1, 2])}])
    monkeypatch.setattr(SourceDestinationFactory, "get_source", lambda self: source)

    run_ingest(
        source_uri="spanner://placeholder",
        dest_uri=_duckdb_uri(tmp_path),
        source_table="events",
        dest_table="out.events",
        sql_backend="default",
        progress="log",
    )

    assert source.captured["sql_backend"] == "sqlalchemy"
    with duckdb.connect(str(tmp_path / "warehouse.duckdb")) as connection:
        assert connection.sql("SELECT id FROM out.events").fetchall() == [(1,)]
        assert connection.sql(
            "SELECT value FROM out.events__tags ORDER BY value"
        ).fetchall() == [(1,), (2,)]


def test_mysql_source_maps_empty_dates(tmp_path, monkeypatch):
    source = _RowsSource(
        [
            {
                "id": 1,
                "empty_date": "0000-00-00",
                "empty_datetime": "0000-00-00 00:00:00",
            }
        ]
    )
    monkeypatch.setattr(SourceDestinationFactory, "get_source", lambda self: source)

    run_ingest(
        source_uri="mysql://placeholder",
        dest_uri=_duckdb_uri(tmp_path),
        source_table="events",
        dest_table="out.events",
        progress="log",
    )

    with duckdb.connect(str(tmp_path / "warehouse.duckdb")) as connection:
        rows = connection.sql(
            "SELECT empty_date, empty_datetime FROM out.events"
        ).fetchall()
    assert rows == [(date(1970, 1, 1), datetime(1970, 1, 1, tzinfo=timezone.utc))]


def test_source_validation_error_is_reraised(tmp_path, monkeypatch):
    monkeypatch.setattr(
        SourceDestinationFactory,
        "get_source",
        lambda self: _RaisingSource(),
    )

    with pytest.raises(ValidationError, match="source rejected"):
        run_ingest(
            source_uri="file://placeholder.csv",
            dest_uri=_duckdb_uri(tmp_path),
            source_table="events",
            dest_table="out.events",
            progress="log",
        )


def test_mmap_to_clickhouse_applies_arrow_list_adapter(tmp_path, monkeypatch):
    import omniload.source.arrow.adapter as arrow

    seen = []
    original_as_list = arrow.as_list

    def as_list_spy(table):
        seen.append(table)
        yield from original_as_list(table)

    monkeypatch.setattr(arrow, "as_list", as_list_spy)
    destination = _DuckDbDestination(tmp_path / "warehouse.duckdb")
    monkeypatch.setattr(
        SourceDestinationFactory, "get_source", lambda self: _ArrowRowsSource()
    )
    monkeypatch.setattr(
        SourceDestinationFactory, "get_destination", lambda self: destination
    )

    run_ingest(
        source_uri="mmap:///placeholder.arrow",
        dest_uri="clickhouse://user:pass@host:8123/db",
        source_table="events",
        dest_table="out.events",
        progress="log",
    )

    assert len(seen) == 1
    assert seen[0].num_rows == 2
    with duckdb.connect(str(tmp_path / "warehouse.duckdb")) as connection:
        assert connection.sql("SELECT id FROM out.events ORDER BY id").fetchall() == [
            (1,),
            (2,),
        ]


def test_mongodb_source_gets_type_hint_map(tmp_path, monkeypatch):
    monkeypatch.setattr(
        MongoDbSource,
        "dlt_source",
        lambda self, uri, table, **kwargs: _RowsSource([{"id": 1}]).dlt_source(
            uri, table, **kwargs
        ),
    )
    monkeypatch.setattr(
        SourceDestinationFactory,
        "get_source",
        lambda self: MongoDbSource(),
    )
    from omniload.core.resource import TypeHintMap

    seen = []

    def type_hint_map(self, item):
        seen.append(item)
        return item

    monkeypatch.setattr(TypeHintMap, "type_hint_map", type_hint_map)

    run_ingest(
        source_uri="mongodb://localhost:27017",
        dest_uri=_duckdb_uri(tmp_path),
        source_table="mydb.events",
        dest_table="out.events",
        progress="log",
    )

    assert seen == [{"id": 1}]
    with duckdb.connect(str(tmp_path / "warehouse.duckdb")) as connection:
        assert connection.sql("SELECT id FROM out.events").fetchall() == [(1,)]


def test_athena_partition_hint_is_applied(tmp_path, monkeypatch):
    destination = AthenaDestination()
    monkeypatch.setattr(
        destination,
        "dlt_dest",
        lambda uri, **kwargs: dlt.destinations.duckdb(
            str(tmp_path / "warehouse.duckdb")
        ),
    )
    monkeypatch.setattr(
        destination,
        "dlt_run_params",
        lambda uri, table, **kwargs: {"dataset_name": "out", "table_name": "events"},
    )
    monkeypatch.setattr(
        SourceDestinationFactory, "get_destination", lambda self: destination
    )
    monkeypatch.setattr(
        SourceDestinationFactory,
        "get_source",
        lambda self: _RowsSource([{"id": 1, "day": "2026-01-01"}]),
    )
    calls = []
    monkeypatch.setattr(
        "omniload.codec.hint.apply_athena_hints",
        lambda source, partition, hints: calls.append((partition, dict(hints))),
    )

    run_ingest(
        source_uri="file://placeholder.csv",
        dest_uri="athena://?bucket=s3://bucket&access_key_id=k"
        "&secret_access_key=s&region_name=us-east-1",
        source_table="events",
        dest_table="out.events",
        partition_by="day",
        progress="log",
    )

    assert calls and calls[0][0] == "day"


def test_clickhouse_destination_applies_adapter(tmp_path, monkeypatch):
    destination = ClickhouseDestination()
    monkeypatch.setattr(
        destination,
        "dlt_dest",
        lambda uri, **kwargs: dlt.destinations.duckdb(
            str(tmp_path / "warehouse.duckdb")
        ),
    )
    monkeypatch.setattr(
        destination,
        "dlt_run_params",
        lambda uri, table, **kwargs: {"dataset_name": "out", "table_name": "events"},
    )
    monkeypatch.setattr(
        SourceDestinationFactory, "get_destination", lambda self: destination
    )
    monkeypatch.setattr(
        SourceDestinationFactory,
        "get_source",
        lambda self: _RowsSource([{"id": 1}]),
    )
    calls = []
    import dlt.destinations.adapters as adapters

    monkeypatch.setattr(
        adapters, "clickhouse_adapter", lambda x, **kwargs: calls.append(kwargs)
    )

    run_ingest(
        source_uri="file://placeholder.csv",
        dest_uri="clickhouse://user:pass@host:8123/db?secure=0&engine=merge_tree",
        source_table="events",
        dest_table="out.events",
        progress="log",
    )

    assert calls[0]["table_engine_type"] == "merge_tree"


def test_yield_limit_keeps_a_deduplicated_incremental(tmp_path, monkeypatch):
    import omniload.core.resource as resource_module

    source = _RowsSource([{"id": 1, "cursor": 1}, {"id": 2, "cursor": 2}])
    incremental = Incremental("cursor", primary_key=())
    calls = []
    original_drop_seen_rows = resource_module.drop_seen_rows

    def drop_seen_rows_spy(resource, incremental_arg, primary_key):
        calls.append((resource, incremental_arg, primary_key))
        return original_drop_seen_rows(resource, incremental_arg, primary_key)

    monkeypatch.setattr(SourceDestinationFactory, "get_source", lambda self: source)
    monkeypatch.setattr(
        resource_module,
        "loads_newest_rows_again",
        lambda resource: incremental,
    )
    monkeypatch.setattr(resource_module, "drop_seen_rows", drop_seen_rows_spy)

    run_ingest(
        source_uri="file://placeholder.csv",
        dest_uri=_duckdb_uri(tmp_path),
        source_table="events",
        dest_table="out.events",
        yield_limit=1,
        progress="log",
    )

    assert len(calls) == 1
    assert calls[0][1] is incremental
    assert calls[0][2] is None
    with duckdb.connect(str(tmp_path / "warehouse.duckdb")) as connection:
        count = connection.sql("SELECT count(*) FROM out.events").fetchall()[0][0]
    assert count == 1


def test_bigquery_json_returning_source_keeps_default_loader_format(
    tmp_path, monkeypatch
):
    from dlt.pipeline import Pipeline

    destination = _DuckDbDestination(tmp_path / "warehouse.duckdb")
    calls = []
    original_run = Pipeline.run

    def run(pipeline, *args, **kwargs):
        calls.append(kwargs)
        return original_run(pipeline, *args, **kwargs)

    monkeypatch.setattr(Pipeline, "run", run)
    monkeypatch.setattr(
        SourceDestinationFactory, "get_source", lambda self: _RowsSource([{"id": 1}])
    )
    monkeypatch.setattr(
        SourceDestinationFactory, "get_destination", lambda self: destination
    )

    run_ingest(
        source_uri="notion://placeholder",
        dest_uri="bigquery://project",
        source_table="events",
        dest_table="out.events",
        progress="log",
    )

    assert calls[0]["loader_file_format"] is None
    with duckdb.connect(str(tmp_path / "warehouse.duckdb")) as connection:
        assert connection.sql("SELECT id FROM out.events").fetchall() == [(1,)]
