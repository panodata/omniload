"""Unit coverage for the Delta Lake source and destination adapters.

These exercise URI parsing, table-name grammar, credential handling and option
forwarding, none of which need a Delta table on disk. The end-to-end read and
write loads live in ``tests/warehouse/lakehouse/test_delta.py``.
"""

import contextlib
from pathlib import Path
from typing import Any
from unittest import mock

import pytest
from dlt.common.storages.fsspec_filesystem import fsspec_from_config
from dlt_filesystem.error import MissingConnectorOption

from omniload.error import ValidationError
from omniload.source.deltalake.adapter import DEFAULT_BATCH_SIZE, deltalake_source
from omniload.source.deltalake.api import DeltaLakeSource
from omniload.target.deltalake import DeltaLakeDestination


def _local_delta_uri(path) -> str:
    """Return a canonical ``file+delta://`` URI for a local path."""
    return Path(path).as_uri().replace("file://", "file+delta://", 1)


def passed_params(destination):
    """Return the parameters the adapter hands to the dlt filesystem destination.

    Deliberately not `destination.configuration(...)`. Resolving a configuration
    reaches the ambient environment for anything the URI does not supply, so a
    test written against a resolved config passes on a machine that happens to
    carry AWS or GCP configuration and fails on a runner that does not.
    """
    return destination.config_params


def configuration(destination, dataset_name="analytics"):
    """Resolve the configuration a dlt filesystem destination loads with.

    Only for the case whose point is what dlt does with the parameters. It
    supplies its own credentials in the URI, so resolution does not fall through
    to the environment.
    """
    spec = destination.spec()._bind_dataset_name(dataset_name=dataset_name)
    return destination.configuration(spec)


# --- destination: credentials reach dlt, and stay out of the storage path ---


def test_destination_query_becomes_typed_credentials():
    """URI credentials resolve onto dlt's AwsCredentials fields rather than being
    handed over as raw query values dlt has no field to map them onto."""
    destination = DeltaLakeDestination().dlt_dest(
        "s3+delta://my-bucket/lakehouse?access_key_id=AKIA123&secret_access_key=SECRET"
    )
    credentials = passed_params(destination)["credentials"]

    assert credentials.aws_access_key_id == "AKIA123"
    assert credentials.aws_secret_access_key == "SECRET"  # noqa: S105 - fixture value


def test_destination_query_is_not_part_of_the_object_key():
    """The query never travels in the bucket URL: dlt reads that as the storage
    path, which would make the secret part of the object key."""
    destination = DeltaLakeDestination().dlt_dest(
        "s3+delta://my-bucket/lakehouse?access_key_id=AKIA123&secret_access_key=SECRET"
    )
    config = configuration(destination)
    _, path = fsspec_from_config(config)

    assert config.bucket_url == "s3://my-bucket/lakehouse"
    assert path == "my-bucket/lakehouse"
    assert "access_key_id" not in path
    assert "SECRET" not in path


def test_destination_without_query_leaves_credentials_to_dlt():
    """A bare bucket URL passes no credentials at all, so dlt resolves them from
    the environment as it does for every other filesystem destination."""
    destination = DeltaLakeDestination().dlt_dest("s3+delta://my-bucket/lakehouse")

    assert passed_params(destination) == {"bucket_url": "s3://my-bucket/lakehouse"}


def test_destination_partial_credentials_name_the_missing_option():
    """Half a credential set asked for that credential to be used, so it fails
    naming what is absent rather than silently falling back to the environment."""
    with pytest.raises(MissingConnectorOption, match="secret_access_key"):
        DeltaLakeDestination().dlt_dest(
            "s3+delta://my-bucket/lakehouse?access_key_id=AKIA123"
        )


@pytest.mark.parametrize(
    ("query", "endpoint_url", "region_name"),
    [
        ("endpoint_url=http://localhost:4566", "http://localhost:4566", None),
        ("region=eu-west-1", None, "eu-west-1"),
        (
            "endpoint_url=http://localhost:4566&region=eu-west-1",
            "http://localhost:4566",
            "eu-west-1",
        ),
    ],
)
def test_destination_query_naming_no_key_leaves_the_keys_to_dlt(
    query, endpoint_url, region_name
):
    """A query that names neither key still carries its endpoint and region, and
    leaves the keys to the AWS SDK's default chain, as a role-based runtime needs."""
    destination = DeltaLakeDestination().dlt_dest(
        f"s3+delta://my-bucket/lakehouse?{query}"
    )
    params = passed_params(destination)
    credentials = params["credentials"]

    assert params["bucket_url"] == "s3://my-bucket/lakehouse"
    assert credentials.aws_access_key_id is None
    assert credentials.aws_secret_access_key is None
    assert credentials.endpoint_url == endpoint_url
    assert credentials.region_name == region_name


@pytest.mark.parametrize(
    ("query", "missing"),
    [
        ("access_key_id=", "access_key_id"),
        ("access_key_id=&secret_access_key=", "access_key_id"),
        ("access_key_id=&endpoint_url=http://localhost:4566", "access_key_id"),
        ("access_key_id=&region=eu-west-1", "access_key_id"),
        ("access_key_id=AKIA123&secret_access_key=", "secret_access_key"),
        ("secret_access_key=SECRET", "access_key_id"),
        ("secret_access_key=SECRET&endpoint_url=http://x:1", "access_key_id"),
        ("endpoint_url=", "endpoint_url"),
        ("region=", "region"),
        ("endpoint_url=&region=eu-west-1", "endpoint_url"),
        ("region=&endpoint_url=http://localhost:4566", "region"),
    ],
)
def test_destination_blank_or_partial_credentials_are_refused(query, missing):
    """A key the URI names, even blank, asked for that key to be used, so it is
    refused naming what is missing rather than replaced by the environment's."""
    with pytest.raises(MissingConnectorOption, match=missing):
        DeltaLakeDestination().dlt_dest(f"s3+delta://my-bucket/lakehouse?{query}")


@pytest.mark.parametrize(
    ("uri", "missing"),
    [
        ("gs+delta://my-bucket/lakehouse?credentials_path=", "credentials_path"),
        ("az+delta://container/lakehouse?account_name=", "account_name"),
    ],
)
def test_destination_blank_only_query_is_refused_on_gcs_and_azure(uri, missing):
    """A query naming only blank options is refused, not read as no query, which
    would leave the credentials to the environment."""
    with pytest.raises(MissingConnectorOption, match=missing):
        DeltaLakeDestination().dlt_dest(uri)


def test_destination_keyless_query_validates_the_endpoint_url():
    with pytest.raises(ValueError, match="Invalid endpoint_url"):
        DeltaLakeDestination().dlt_dest(
            "s3+delta://my-bucket/lakehouse?endpoint_url=not-a-url"
        )


@pytest.mark.parametrize(
    "uri",
    [
        "s3+delta://my-bucket/lakehouse?layout=x",
        "s3+delta://my-bucket/lakehouse?layout=",
        "s3+delta://my-bucket/lakehouse?layout=x&endpoint_url=http://localhost:4566",
        "s3+delta://my-bucket/lakehouse?access_key_id=AKIA123&secret_access_key=SECRET&layout=x",
        "file+delta:///data/delta-catalog?layout=x",
        "file+delta:///data/delta-catalog?layout=",
        "gs+delta://my-bucket/lakehouse?layout=x",
        "gs+delta://my-bucket/lakehouse?credentials_path=/tmp/sa.json&layout=x",
        "az+delta://container/lakehouse?layout=x",
        "az+delta://container/lakehouse?account_name=acct&account_key=KEY&layout=x",
        "hdfs+delta://namenode:8020/lakehouse?layout=x",
        "lakefs+delta://repo/main/lakehouse?layout=x",
    ],
)
def test_destination_refuses_the_layout_option(uri):
    """`layout` shapes blob destination paths, which a Delta table does not use.
    It is refused, blank or not, rather than ignored or read as a keyless query."""
    with pytest.raises(ValidationError, match="does not support the 'layout' URI"):
        DeltaLakeDestination().dlt_dest(uri)


@pytest.mark.parametrize(
    ("query", "unknown"),
    [
        ("regoin=eu-west-1", "regoin"),
        ("access_key=TEST&secret_key=TEST", "access_key, secret_key"),
        ("endpoint_url=http://localhost:4566&endpoint=http://x:1", "endpoint"),
    ],
)
def test_destination_refuses_unknown_options_on_a_keyless_query(query, unknown):
    """Without keys the default chain supplies them, so an option S3 does not read
    is refused rather than dropped: a typo must not run the job on the
    environment's credentials or region."""
    with pytest.raises(ValidationError, match=f"option\\(s\\) {unknown}\\."):
        DeltaLakeDestination().dlt_dest(f"s3+delta://my-bucket/lakehouse?{query}")


def test_destination_local_catalog_needs_no_credentials():
    destination = DeltaLakeDestination().dlt_dest("file+delta:///data/delta-catalog")

    assert passed_params(destination) == {"bucket_url": "file:///data/delta-catalog"}


@pytest.mark.parametrize(
    ("uri", "bucket_url"),
    [
        (
            "lakefs+delta://repo/main/lakehouse?host=lakefs.example.com&verify_ssl=false",
            "lakefs://repo/main/lakehouse",
        ),
        (
            "hdfs+delta://namenode:8020/lakehouse?user=alice",
            "hdfs://namenode:8020/lakehouse",
        ),
    ],
)
def test_destination_strips_the_query_for_unmodelled_protocols(uri, bucket_url):
    """lakeFS and HDFS have no dlt credential spec. Their query is still kept out
    of the bucket URL, and not forwarded raw to the fsspec backend, which would
    hand a constructor the string "false" where it expects False."""
    assert passed_params(DeltaLakeDestination().dlt_dest(uri)) == {
        "bucket_url": bucket_url
    }


def test_destination_builds_gcs_credentials(tmp_path):
    """Every cloud destination scheme in the registry constructs, not just S3."""
    key_file = tmp_path / "sa.json"
    key_file.write_text('{"type": "service_account", "project_id": "demo"}')
    destination = DeltaLakeDestination().dlt_dest(
        f"gs+delta://my-bucket/lakehouse?credentials_path={key_file}"
    )
    params = passed_params(destination)

    assert params["bucket_url"] == "gs://my-bucket/lakehouse"
    assert params["credentials"]["project_id"] == "demo"


def test_destination_builds_azure_credentials():
    destination = DeltaLakeDestination().dlt_dest(
        "az+delta://my-container/lakehouse?account_name=demo&account_key=c2VjcmV0"
    )
    params = passed_params(destination)

    assert params["bucket_url"] == "az://my-container/lakehouse"
    assert params["credentials"].azure_storage_account_name == "demo"


# --- table names: one grammar across source and destination ---


def test_destination_names_delta_lake_in_its_table_error():
    """The destination reports itself, not the 'SQL destination' base class."""
    with pytest.raises(ValidationError, match="'Delta Lake' table name"):
        DeltaLakeDestination().dlt_run_params("file+delta:///catalog", "events")


def scanned_uri(table, uri="file+delta:///catalog"):
    """Return the catalog URI the source hands to Polars for one table name."""
    seen = {}

    def record(target, storage_options=None):
        seen["uri"] = target
        raise StopIteration

    source = DeltaLakeSource().dlt_source(uri=uri, table=table)
    resource = next(iter(source.resources.values()))
    with mock.patch("polars.scan_delta", record):
        with contextlib.suppress(Exception):
            list(resource)
    return seen.get("uri")


def test_source_reads_a_directory_whose_name_contains_a_dot():
    """A catalog directory named `my.schema` is addressable by quoting it, the
    spelling the rest of the project already accepts. Splitting on a raw dot
    could not reach it."""
    assert scanned_uri('"my.schema".events') == "file:///catalog/my.schema/events"


def test_source_builds_one_directory_per_component():
    assert scanned_uri("analytics.events") == "file:///catalog/analytics/events"


@pytest.mark.parametrize(
    "table",
    [
        '"..".events',
        '".".events',
        '"a/b".events',
        '"a\\b".events',
        'analytics."../x"',
    ],
)
def test_source_rejects_a_component_that_is_not_one_directory(table):
    """A quoted component is one identifier to the grammar but one directory
    here, so a separator or a parent reference must not widen the address."""
    with pytest.raises(ValidationError, match="single directory name"):
        DeltaLakeSource().dlt_source(uri="file+delta:///catalog", table=table)


def test_source_rejects_an_unqualified_table_name():
    with pytest.raises(ValidationError, match="'Delta Lake' table name"):
        DeltaLakeSource().dlt_source(uri="file+delta:///catalog", table="events")


def test_source_leaves_a_unity_catalog_table_name_alone():
    """Unity Catalog addresses the table in the URI, so the adapter appends no
    path components and does not impose the two-component grammar."""
    assert (
        scanned_uri("", uri="uc+delta://catalog.schema.table")
        == "uc://catalog.schema.table"
    )


# --- run options the source used to drop ---


def test_source_rejects_a_requested_incremental_key(tmp_path):
    """--incremental-key is cleared before dlt_source is called, so the guard has
    to read the requested value to reject it rather than ignore it."""
    with pytest.raises(ValueError, match="incrementality on its own"):
        DeltaLakeSource().dlt_source(
            uri=_local_delta_uri(tmp_path),
            table="analytics.events",
            incremental_key=None,
            requested_incremental_key="updated_at",
        )


def test_source_honours_run_disposition():
    """Delta Lake accepts an explicit run-level --incremental-strategy, unlike the
    SaaS sources whose resource-level disposition must win."""
    assert DeltaLakeSource().handles_incrementality() is True
    assert DeltaLakeSource().honours_run_disposition() is True


def test_source_forwards_page_size_as_the_batch_size(tmp_path, monkeypatch):
    """--page-size reaches the Polars batch size instead of being dropped. It
    always arrives with a value, so it is what sets the batch size in a CLI run."""
    seen = {}

    def record(uri, table, batch_size=None):
        seen["batch_size"] = batch_size
        return ()

    monkeypatch.setattr(
        "omniload.source.deltalake.adapter.deltalake_source", record, raising=True
    )
    DeltaLakeSource().dlt_source(
        uri=_local_delta_uri(tmp_path), table="analytics.events", page_size=1000
    )

    assert seen["batch_size"] == 1000


def test_adapter_falls_back_when_no_batch_size_is_given(monkeypatch):
    """A direct call to the adapter, which the CLI path never makes, still gets a
    batch size rather than passing None to Polars."""
    seen = {}

    def record(target, storage_options=None, **kwargs):
        raise StopIteration

    def collect(chunk_size=None, **kwargs):
        seen["chunk_size"] = chunk_size
        return iter(())

    class Frame:
        collect_batches = staticmethod(collect)

    monkeypatch.setattr("polars.scan_delta", lambda *a, **k: Frame())
    resource = next(
        iter(
            deltalake_source(
                "file:///catalog", "a.b", batch_size=None
            ).resources.values()
        )
    )
    list(resource)

    assert seen["chunk_size"] == DEFAULT_BATCH_SIZE


class _SourceWithDeclaredMergeKey:
    """A source-owned merge resource carrying a primary key and a merge key."""

    def __init__(
        self,
        rows,
        merge_key="day",
        write_disposition: Any = "merge",
        primary_key: Any = "id",
    ):
        self.rows = rows
        self.primary_key = primary_key
        self.merge_key = merge_key
        self.write_disposition = write_disposition

    def handles_incrementality(self) -> bool:
        return True

    def declared_merge_key_resource(self, uri, table):
        return "events"

    def dlt_source(self, uri, table, **kwargs):
        import dlt

        rows = list(self.rows)

        @dlt.resource(
            name="events",
            write_disposition=self.write_disposition,
            primary_key=self.primary_key,
            merge_key=self.merge_key,
        )
        def events():
            yield from rows

        return events()


def _run_stub_source(tmp_path, monkeypatch, source, dest_uri, **kwargs):
    from omniload import run_ingest
    from omniload.core.factory import SourceDestinationFactory

    monkeypatch.setattr(SourceDestinationFactory, "get_source", lambda self: source)
    return run_ingest(
        source_uri="file://placeholder.csv",
        source_table="events",
        dest_uri=dest_uri,
        dest_table="out.events",
        pipelines_dir=str(tmp_path / "pipelines"),
        progress="log",
        **kwargs,
    )


def test_source_declared_merge_key_replaces_the_day_in_duckdb(tmp_path, monkeypatch):
    import duckdb

    source = _SourceWithDeclaredMergeKey(
        [{"id": 1, "day": "2024-01-01", "name": "old"}]
    )
    dest_uri = f"duckdb:///{tmp_path / 'warehouse.duckdb'}"
    _run_stub_source(tmp_path, monkeypatch, source, dest_uri)
    source.rows = [{"id": 2, "day": "2024-01-01", "name": "new"}]
    _run_stub_source(tmp_path, monkeypatch, source, dest_uri)

    with duckdb.connect(str(tmp_path / "warehouse.duckdb")) as conn:
        rows = conn.sql("select id, name from out.events order by id").fetchall()
    assert rows == [(2, "new")]


@pytest.mark.parametrize("primary_key", ["id", ["id", "day"]])
def test_delta_rejects_a_source_declared_merge_key(tmp_path, monkeypatch, primary_key):
    """Also with a merge key that is only a part of the primary key."""
    source = _SourceWithDeclaredMergeKey(
        [{"id": 1, "day": "2024-01-01", "name": "old"}], primary_key=primary_key
    )
    with pytest.raises(ValidationError) as exc:
        _run_stub_source(
            tmp_path, monkeypatch, source, _local_delta_uri(tmp_path / "lake")
        )
    assert str(exc.value) == (
        "The 'file+delta' destination uses the 'upsert' merge strategy for resource "
        "'events', which ignores the merge key declared by the source. Use a "
        "destination or table format that supports the 'delete-insert' merge "
        "strategy, or '--full-refresh' to drop and reload the table."
    )
    assert not (tmp_path / "lake" / "out" / "events").exists()


def test_delta_rejects_a_source_declared_merge_key_in_a_dry_run(tmp_path, monkeypatch):
    source = _SourceWithDeclaredMergeKey(
        [{"id": 1, "day": "2024-01-01", "name": "old"}]
    )
    monkeypatch.setattr(
        source,
        "dlt_source",
        mock.MagicMock(side_effect=AssertionError("source must not be constructed")),
    )
    with pytest.raises(ValidationError) as exc:
        _run_stub_source(
            tmp_path,
            monkeypatch,
            source,
            _local_delta_uri(tmp_path / "lake"),
            dry_run=True,
        )
    assert str(exc.value) == (
        "The 'file+delta' destination uses the 'upsert' merge strategy for resource "
        "'events', which ignores the merge key declared by the source. Use a "
        "destination or table format that supports the 'delete-insert' merge "
        "strategy, or '--full-refresh' to drop and reload the table."
    )
    assert not (tmp_path / "lake").exists()


def test_delta_dry_run_refuses_adjust_merge_key_without_connecting(
    tmp_path, monkeypatch
):
    from omniload import run_ingest
    from omniload.source.adjust.api import AdjustSource

    monkeypatch.setattr(
        AdjustSource,
        "dlt_source",
        mock.MagicMock(side_effect=AssertionError("source must not be constructed")),
    )
    with pytest.raises(ValidationError, match="resource 'campaigns'"):
        run_ingest(
            source_uri="adjust://?api_key=testing",
            source_table="campaigns",
            dest_uri=_local_delta_uri(tmp_path / "lake"),
            dest_table="out.campaigns",
            dry_run=True,
            progress="log",
        )


def test_delta_dry_run_refuses_indeed_merge_key_without_connecting(
    tmp_path, monkeypatch
):
    from omniload import run_ingest
    from omniload.source.indeed.api import IndeedSource

    monkeypatch.setattr(
        IndeedSource,
        "dlt_source",
        mock.MagicMock(side_effect=AssertionError("source must not be constructed")),
    )
    with pytest.raises(ValidationError, match="resource 'traffic_stats'"):
        run_ingest(
            source_uri="indeed://?client_id=a&client_secret=b&employer_id=c",
            source_table="traffic_stats",
            dest_uri=_local_delta_uri(tmp_path / "lake"),
            dest_table="out.traffic_stats",
            dry_run=True,
            progress="log",
        )


def test_delta_dry_run_allows_an_adjust_resource_without_a_merge_key(
    tmp_path, monkeypatch
):
    """Adjust's `events` resource replaces, so it is not refused for a merge key."""
    from omniload import run_ingest
    from omniload.source.adjust.api import AdjustSource

    monkeypatch.setattr(
        AdjustSource,
        "dlt_source",
        mock.MagicMock(side_effect=AssertionError("source must not be constructed")),
    )
    assert (
        run_ingest(
            source_uri="adjust://?api_key=testing",
            source_table="events",
            dest_uri=_local_delta_uri(tmp_path / "lake"),
            dest_table="out.events",
            dry_run=True,
            progress="log",
        )
        is None
    )


@pytest.mark.parametrize("merge_key", ["day", "id"])
def test_delta_rejects_an_unsupported_source_declared_merge_strategy(
    tmp_path, monkeypatch, merge_key
):
    """Also with a merge key that equals the primary key."""
    source = _SourceWithDeclaredMergeKey(
        [{"id": 1, "day": "2024-01-01", "name": "old"}],
        merge_key=merge_key,
        write_disposition={"disposition": "merge", "strategy": "delete-insert"},
    )
    with pytest.raises(ValidationError) as exc:
        _run_stub_source(
            tmp_path, monkeypatch, source, _local_delta_uri(tmp_path / "lake")
        )
    assert str(exc.value) == (
        "The 'file+delta' destination does not support the 'delete-insert' merge "
        "strategy declared by resource 'events'. Supported merge strategies for "
        "this table: upsert, insert-only, cdc. Use a destination or table format "
        "that supports it, or '--full-refresh' to drop and reload the table."
    )


@pytest.mark.parametrize(
    ("dest_uri", "dest_scheme"),
    [
        ("s3://bucket/lake", "s3"),
        ("mongodb://localhost:27017", "mongodb"),
    ],
)
@pytest.mark.parametrize("dry_run", [False, True])
def test_destination_without_merge_strategy_rejects_a_source_declared_merge_key(
    tmp_path, monkeypatch, dest_uri, dest_scheme, dry_run
):
    source = _SourceWithDeclaredMergeKey(
        [{"id": 1, "day": "2024-01-01", "name": "old"}]
    )
    with pytest.raises(ValidationError) as exc:
        _run_stub_source(tmp_path, monkeypatch, source, dest_uri, dry_run=dry_run)
    full_refresh_hint = (
        ", or '--full-refresh' to drop and reload the table"
        if dest_scheme == "s3"
        else ""
    )
    assert str(exc.value) == (
        f"The '{dest_scheme}' destination has no merge strategy for this table, so it "
        "cannot use the merge key declared by resource 'events'. Use a destination or "
        "table format that supports the 'delete-insert' merge strategy"
        f"{full_refresh_hint}."
    )


@pytest.mark.parametrize("dry_run", [False, True])
def test_mongodb_full_refresh_does_not_bypass_a_source_declared_merge_key(
    tmp_path, monkeypatch, dry_run
):
    source = _SourceWithDeclaredMergeKey(
        [{"id": 1, "day": "2024-01-01", "name": "old"}]
    )
    with pytest.raises(ValidationError) as exc:
        _run_stub_source(
            tmp_path,
            monkeypatch,
            source,
            "mongodb://localhost:27017",
            dry_run=dry_run,
            full_refresh=True,
        )
    assert str(exc.value) == (
        "The 'mongodb' destination has no merge strategy for this table, so it "
        "cannot use the merge key declared by resource 'events'. Use a destination or "
        "table format that supports the 'delete-insert' merge strategy."
    )


def test_object_storage_full_refresh_dry_run_accepts_a_source_declared_merge_key(
    tmp_path, monkeypatch
):
    source = _SourceWithDeclaredMergeKey(
        [{"id": 1, "day": "2024-01-01", "name": "old"}]
    )
    assert (
        _run_stub_source(
            tmp_path,
            monkeypatch,
            source,
            "s3://bucket/lake",
            dry_run=True,
            full_refresh=True,
        )
        is None
    )


@pytest.mark.parametrize("scheme", ["csv", "file"])
def test_local_single_file_destination_accepts_a_source_declared_merge_key(
    tmp_path, monkeypatch, scheme
):
    output = tmp_path / "out.csv"
    dest_uri = f"{scheme}://{output}"
    source = _SourceWithDeclaredMergeKey(
        [
            {"id": 1, "day": "2024-01-01", "name": "old"},
            {"id": 2, "day": "2024-01-01", "name": "other"},
        ]
    )
    _run_stub_source(tmp_path, monkeypatch, source, dest_uri)
    source.rows = [{"id": 2, "day": "2024-01-01", "name": "new"}]
    _run_stub_source(tmp_path, monkeypatch, source, dest_uri)
    assert output.read_text().splitlines() == ["id,day,name", "2,2024-01-01,new"]


def test_delta_full_refresh_loads_a_source_declared_merge_key(tmp_path, monkeypatch):
    import polars as pl

    dest_uri = _local_delta_uri(tmp_path / "lake")
    source = _SourceWithDeclaredMergeKey(
        [{"id": 1, "day": "2024-01-01", "name": "old"}]
    )
    _run_stub_source(tmp_path, monkeypatch, source, dest_uri, full_refresh=True)
    source.rows = [{"id": 2, "day": "2024-01-01", "name": "new"}]
    _run_stub_source(tmp_path, monkeypatch, source, dest_uri, full_refresh=True)
    table = pl.read_delta(str(tmp_path / "lake" / "out" / "events"))
    assert table.select(["id", "day", "name"]).to_dicts() == [
        {"id": 2, "day": "2024-01-01", "name": "new"}
    ]


def test_delta_full_refresh_dry_run_accepts_a_source_declared_merge_key(
    tmp_path, monkeypatch
):
    source = _SourceWithDeclaredMergeKey(
        [{"id": 1, "day": "2024-01-01", "name": "old"}]
    )
    assert (
        _run_stub_source(
            tmp_path,
            monkeypatch,
            source,
            _local_delta_uri(tmp_path / "lake"),
            dry_run=True,
            full_refresh=True,
        )
        is None
    )


class _SourceWithPrimaryKey:
    """A source-owned merge resource with only a primary key."""

    def __init__(self, rows):
        self.rows = rows

    def handles_incrementality(self) -> bool:
        return False

    def dlt_source(self, uri, table, **kwargs):
        import dlt

        rows = list(self.rows)

        @dlt.resource(name="events", write_disposition="merge", primary_key="id")
        def events():
            yield from rows

        return events()


def test_source_declared_merge_key_overrides_a_persisted_upsert_strategy(
    tmp_path, monkeypatch
):
    import duckdb

    dest_uri = f"duckdb:///{tmp_path / 'warehouse.duckdb'}"
    first = _SourceWithPrimaryKey(
        [
            {"id": 1, "day": "2024-01-01", "name": "old"},
            {"id": 2, "day": "2024-01-01", "name": "other"},
        ]
    )
    _run_stub_source(
        tmp_path, monkeypatch, first, dest_uri, incremental_strategy="upsert"
    )
    second = _SourceWithDeclaredMergeKey(
        [{"id": 3, "day": "2024-01-01", "name": "new"}]
    )
    _run_stub_source(tmp_path, monkeypatch, second, dest_uri)
    with duckdb.connect(str(tmp_path / "warehouse.duckdb")) as conn:
        rows = conn.sql("select id, name from out.events order by id").fetchall()
    assert rows == [(3, "new")]


def test_delta_rejects_insert_only_with_a_merge_key_equal_to_the_primary_key(
    tmp_path, monkeypatch
):
    """`insert-only` matches on the primary key, but leaves the old row in place."""
    source = _SourceWithDeclaredMergeKey(
        [{"id": 1, "day": "2024-01-01", "name": "old"}],
        merge_key="id",
        write_disposition={"disposition": "merge", "strategy": "insert-only"},
    )
    with pytest.raises(ValidationError, match="uses the 'insert-only' merge strategy"):
        _run_stub_source(
            tmp_path, monkeypatch, source, _local_delta_uri(tmp_path / "lake")
        )


def test_bucket_rejects_upsert_with_a_merge_key_equal_to_the_primary_key(
    tmp_path, monkeypatch
):
    """dlt would append to plain files, whatever strategy the source names."""
    import dlt
    from dlt_filesystem.target.api import S3Destination

    bucket = tmp_path / "bucket"
    monkeypatch.setattr(
        S3Destination,
        "dlt_dest",
        lambda *_, **__: dlt.destinations.filesystem(str(bucket)),
    )
    source = _SourceWithDeclaredMergeKey(
        [{"id": 1, "day": "2024-01-01", "name": "old"}],
        merge_key="id",
        write_disposition={"disposition": "merge", "strategy": "upsert"},
    )
    with pytest.raises(ValidationError, match="merge key declared by"):
        _run_stub_source(tmp_path, monkeypatch, source, "s3://bucket/lake")
    assert not bucket.exists()
