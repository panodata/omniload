import os
import sys
import unittest
from typing import Any
from unittest.mock import patch

import dlt
import oracledb
import pendulum
import pytest
from dlt.sources.credentials import ConnectionStringCredentials

import omniload.source.adjust.adapter
from omniload.core.router import SqlSourceRouter
from omniload.error import ValidationError
from omniload.source.adjust.api import AdjustSource
from omniload.source.couchbase.api import CouchbaseSource
from omniload.source.fluxx.api import FluxxSource
from omniload.source.google_sheets.api import GoogleSheetsSource
from omniload.source.mongodb.api import MongoDbSource


class SqlSourceTest(unittest.TestCase):
    def test_sql_source_requires_two_fields_in_table(self):
        source = SqlSourceRouter()
        with pytest.raises(ValueError):
            uri = "bigquery://my-project"
            source.dlt_source(uri, "onetable")

    def test_table_instance_is_created(self):
        uri = "bigquery://my-project"
        table = "schema.table"

        # monkey patch the sql_table function
        def sql_table(
            credentials: ConnectionStringCredentials,
            schema,
            table,
            incremental,
            backend,
            chunk_size,
            **kwargs,
        ):
            self.assertEqual(str(credentials.to_url()), uri)
            self.assertEqual(schema, "schema")
            self.assertEqual(table, "table")
            self.assertEqual(backend, "sqlalchemy")
            self.assertIsNone(incremental)
            return dlt.resource()

        source = SqlSourceRouter(table_builder=sql_table)
        res = source.dlt_source(uri, table)
        self.assertIsNotNone(res)

    def test_oracle_cx_oracle_uses_oracledb_compatibility_version(self):
        with (
            patch.dict(sys.modules),
            patch.object(oracledb, "__version__", "4.0.2"),
            patch.object(oracledb, "version", "4.0.2"),
        ):
            source = SqlSourceRouter(table_builder=lambda **kwargs: dlt.resource())
            source.dlt_source(
                "oracle+cx_oracle://user:pass@host:1521/?service_name=freepdb1",
                "schema.table",
            )

            self.assertIs(sys.modules["cx_Oracle"], oracledb)
            self.assertEqual(oracledb.version, "8.3.0")

    def test_oracle_cx_oracle_keeps_oracledb_26_version(self):
        with (
            patch.dict(sys.modules),
            patch.object(oracledb, "__version__", "26.2.0"),
            patch.object(oracledb, "version", "26.2.0"),
        ):
            source = SqlSourceRouter(table_builder=lambda **kwargs: dlt.resource())
            source.dlt_source(
                "oracle://user:pass@host:1521/?service_name=freepdb1",
                "schema.table",
            )

            self.assertIs(sys.modules["cx_Oracle"], oracledb)
            self.assertEqual(oracledb.version, "26.2.0")

    def test_oracle_compatibility_version_only_for_cx_oracle_dialect(self):
        # SQLAlchemy's native oracledb dialect reads attributes that only exist
        # from oracledb 2.5 when it sees a version >= 2.5, so it must see the
        # real one.
        cases = [
            ("oracle", "2.4.1", "8.3.0"),
            ("oracle+cx_oracle", "2.4.1", "8.3.0"),
            ("oracle+oracledb", "2.4.1", "2.4.1"),
            ("oracle", "26.2.0", "26.2.0"),
            ("oracle+cx_oracle", "26.2.0", "26.2.0"),
            ("oracle+oracledb", "26.2.0", "26.2.0"),
        ]
        for scheme, installed, expected in cases:
            with (
                self.subTest(scheme=scheme, oracledb=installed),
                patch.dict(sys.modules),
                patch.object(oracledb, "__version__", installed),
                patch.object(oracledb, "version", installed),
            ):
                source = SqlSourceRouter(table_builder=lambda **kwargs: dlt.resource())
                source.dlt_source(
                    f"{scheme}://user:pass@host:1521/?service_name=freepdb1",
                    "schema.table",
                )

                self.assertIs(sys.modules["cx_Oracle"], oracledb)
                self.assertEqual(oracledb.version, expected)

    def test_oracle_native_dialect_sees_real_version_after_cx_oracle_source(self):
        # The shim sets a module-wide attribute, so a cx_oracle source earlier
        # in the same process must not leave 8.3.0 behind for the native one.
        with (
            patch.dict(sys.modules),
            patch.object(oracledb, "__version__", "2.4.1"),
            patch.object(oracledb, "version", "2.4.1"),
        ):
            source = SqlSourceRouter(table_builder=lambda **kwargs: dlt.resource())
            source.dlt_source(
                "oracle://user:pass@host:1521/?service_name=freepdb1",
                "schema.table",
            )
            self.assertEqual(oracledb.version, "8.3.0")

            source.dlt_source(
                "oracle+oracledb://user:pass@host:1521/?service_name=freepdb1",
                "schema.table",
            )
            self.assertEqual(oracledb.version, "2.4.1")

    def test_three_part_name_is_rejected_with_catalog_hint(self):
        source = SqlSourceRouter(table_builder=lambda **kwargs: dlt.resource())

        with pytest.raises(ValueError) as exc_info:
            source.dlt_source("bigquery://my-project", "project.schema.table")

        message = str(exc_info.value)
        self.assertIn("bigquery", message)
        self.assertIn("<schema>.<table>", message)
        self.assertIn("--source-uri", message)

    def test_quoted_dotted_table_name_is_unquoted_for_sql_table(self):
        captured = {}

        def sql_table(**kwargs):
            captured.update(kwargs)
            return dlt.resource()

        source = SqlSourceRouter(table_builder=sql_table)
        source.dlt_source("mssql://user:pass@host/database", "[dbo].[my.table]")

        self.assertEqual(captured["schema"], "dbo")
        self.assertEqual(captured["table"], "my.table")

    def test_sqlite_rewrites_schema_without_losing_a_quoted_dot(self):
        captured = {}

        def sql_table(**kwargs):
            captured.update(kwargs)
            return dlt.resource()

        source = SqlSourceRouter(table_builder=sql_table)
        source.dlt_source("sqlite:///warehouse.db", "[other].[my.table]")

        self.assertEqual(captured["schema"], "main")
        self.assertEqual(captured["table"], "my.table")

    def test_sqlite_driver_variant_parses_tables_like_sqlite(self):
        # `sqlite+turso` is still one SQLite file: an unqualified table, a
        # qualified one and an empty table option all resolve to `main`.
        for table, expected in (
            ("people", "people"),
            ("main.people", "people"),
            ("[other].[my.table]", "my.table"),
            ("", ""),
        ):
            captured: dict = {}

            def sql_table(captured=captured, **kwargs):
                captured.update(kwargs)
                return dlt.resource()

            source = SqlSourceRouter(table_builder=sql_table)
            source.dlt_source("sqlite+turso:///warehouse.db", table)

            self.assertEqual(captured["schema"], "main", table)
            self.assertEqual(captured["table"], expected, table)

    def test_spanner_accepts_only_an_unqualified_table_name(self):
        captured = {}

        def sql_table(**kwargs):
            captured.update(kwargs)
            return dlt.resource()

        source = SqlSourceRouter(table_builder=sql_table)
        uri = (
            "spanner://?project_id=project&instance_id=instance&database=database"
            "&credentials_base64=e30%3D"
        )
        source.dlt_source(uri, "events")

        self.assertEqual(captured["schema"], "")
        self.assertEqual(captured["table"], "events")
        with pytest.raises(ValueError, match="spanner"):
            source.dlt_source(uri, "analytics.events")

    def test_spanner_credentials_do_not_mutate_the_environment(self):
        captured = {}

        def sql_table(**kwargs):
            captured.update(kwargs)
            return dlt.resource()

        source = SqlSourceRouter(table_builder=sql_table)
        uri = (
            "spanner://?project_id=project&instance_id=instance&database=database"
            "&credentials_base64=e30%3D"
        )
        before = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")

        source.dlt_source(uri, "events")

        self.assertEqual(os.environ.get("GOOGLE_APPLICATION_CREDENTIALS"), before)
        self.assertTrue(callable(captured["engine_adapter_callback"]))

    def test_table_instance_is_created_with_incremental(self):
        uri = "bigquery://my-project"
        table = "schema.table"
        incremental_key = "id"

        # monkey patch the sql_table function
        def sql_table(
            credentials: ConnectionStringCredentials,
            schema,
            table,
            incremental,
            backend,
            chunk_size,
            **kwargs,
        ):
            self.assertEqual(str(credentials.to_url()), uri)
            self.assertEqual(schema, "schema")
            self.assertEqual(table, "table")
            self.assertEqual(backend, "sqlalchemy")
            self.assertIsInstance(incremental, dlt.sources.incremental)
            self.assertEqual(incremental.cursor_path, incremental_key)
            return dlt.resource()

        source = SqlSourceRouter(table_builder=sql_table)
        res = source.dlt_source(uri, table, incremental_key=incremental_key)
        self.assertIsNotNone(res)

    @patch("omniload.util.auth.get_databricks_oauth_token")
    def test_databricks_oauth_m2m_credentials(self, mock_get_token):
        """Test that Databricks client_id and client_secret trigger OAuth M2M flow"""
        mock_get_token.return_value = "mocked_access_token"

        uri = "databricks://@hostname?http_path=/sql/1.0/warehouses/abc&catalog=main&client_id=my_client_id&client_secret=my_secret"
        table = "schema.table"

        # Track the URI that gets passed to sql_table
        captured_uri: str = ""

        def sql_table(
            credentials: ConnectionStringCredentials,
            schema,
            table,
            incremental,
            backend,
            chunk_size,
            **kwargs,
        ):
            nonlocal captured_uri
            captured_uri = str(credentials.to_url())
            return dlt.resource()

        source = SqlSourceRouter(table_builder=sql_table)
        source.dlt_source(uri, table)

        # Verify OAuth function was called with correct args
        mock_get_token.assert_called_once_with("hostname", "my_client_id", "my_secret")

        # Verify the URI was reconstructed with the access token
        self.assertIn("token:***@", captured_uri)
        # Verify client_id and client_secret were removed from query params
        self.assertNotIn("client_id", captured_uri)
        self.assertNotIn("client_secret", captured_uri)
        # Verify other query params are preserved
        self.assertIn("http_path", captured_uri)
        self.assertIn("catalog", captured_uri)

    def test_databricks_password_auth_skips_oauth(self):
        """Test that Databricks with password (token) in URI skips OAuth flow"""
        uri = "databricks://token:dapi123abc@hostname?http_path=/sql/1.0/warehouses/abc&catalog=main"
        table = "schema.table"

        # Track the URI that gets passed to sql_table
        captured_uri: str = ""

        def sql_table(
            credentials: ConnectionStringCredentials,
            schema,
            table,
            incremental,
            backend,
            chunk_size,
            **kwargs,
        ):
            nonlocal captured_uri
            captured_uri = str(credentials.to_url())
            return dlt.resource()

        source = SqlSourceRouter(table_builder=sql_table)
        source.dlt_source(uri, table)

        # Verify the URI passes through unchanged (still has the original token)
        self.assertIn("token:***", captured_uri)
        self.assertIn("hostname", captured_uri)

    def test_motherduck_uri_rewrite_is_unchanged(self):
        captured_uri = ""

        def sql_table(credentials: ConnectionStringCredentials, **kwargs):
            nonlocal captured_uri
            captured_uri = credentials.to_native_representation()
            return dlt.resource()

        source = SqlSourceRouter(table_builder=sql_table)
        source.dlt_source("md://analytics?token=secret", "main.widgets")

        self.assertEqual(
            captured_uri,
            "duckdb:///md:analytics?motherduck_token=secret",
        )

    def test_cratedb_uri_rewrite_is_unchanged(self):
        captured_uri = ""

        def sql_table(credentials: ConnectionStringCredentials, **kwargs):
            nonlocal captured_uri
            captured_uri = credentials.to_native_representation()
            return dlt.resource()

        source = SqlSourceRouter(table_builder=sql_table)
        source.dlt_source(
            "cratedb://crate@localhost:4200/?sslmode=require", "doc.widgets"
        )

        self.assertEqual(captured_uri, "crate://crate@localhost:4200/?ssl=true")

    def test_crate_uri_keeps_sslmode_for_dialect(self):
        for sslmode in ["prefer", "require"]:
            captured_uri = ""

            def sql_table(credentials: ConnectionStringCredentials, **kwargs):
                nonlocal captured_uri
                captured_uri = credentials.to_native_representation()
                return dlt.resource()

            source = SqlSourceRouter(table_builder=sql_table)
            source.dlt_source(
                f"crate://crate@localhost:4200/?sslmode={sslmode}", "doc.widgets"
            )

            self.assertEqual(
                captured_uri, f"crate://crate@localhost:4200/?sslmode={sslmode}"
            )


@pytest.mark.parametrize("mode", ["path", "base64"])
def test_spanner_callback_loads_credentials_for_each_connection(
    monkeypatch, tmp_path, mode
):
    import base64
    import json

    from google.oauth2.credentials import Credentials

    captured = {}

    def sql_table(**kwargs):
        captured.update(kwargs)
        return dlt.resource()

    credentials_info = {
        "type": "authorized_user",
        "client_id": "client",
        "client_secret": "secret",
        "refresh_token": "token",
    }
    if mode == "path":
        credentials_file = tmp_path / "credentials.json"
        credentials_file.write_text(json.dumps(credentials_info))
        credentials_param = f"credentials_path={credentials_file}"
    else:
        encoded = base64.b64encode(json.dumps(credentials_info).encode()).decode()
        credentials_param = f"credentials_base64={encoded}"
    uri = (
        "spanner://?project_id=project&instance_id=instance&database=database"
        f"&{credentials_param}"
    )
    source = SqlSourceRouter(table_builder=sql_table)
    source.dlt_source(uri, "events")

    listeners = []

    class FakeEngine:
        def execution_options(self, **kwargs):
            captured["execution_options"] = kwargs
            return self

    monkeypatch.setattr(
        "sqlalchemy.event.listen",
        lambda target, event_name, fn: listeners.append((event_name, fn)),
    )
    engine = FakeEngine()
    result = captured["engine_adapter_callback"](engine)

    assert result is engine
    assert captured["execution_options"] == {"read_only": True}
    assert len(listeners) == 1
    event_name, listener = listeners[0]
    assert event_name == "do_connect"
    first, second = {}, {}
    listener(None, None, (), first)
    listener(None, None, (), second)
    assert isinstance(first["credentials"], Credentials)
    assert isinstance(second["credentials"], Credentials)
    assert first["credentials"] is not second["credentials"]


@pytest.mark.parametrize("table", ["doc.widgets", "query:SELECT 1 AS id"])
@pytest.mark.parametrize("sslmode", ["verify_ca", "on", "true", "require,disable"])
def test_a_cratedb_sslmode_that_is_none_is_refused(table, sslmode):
    """It would turn TLS off, and reflection would send the password in plaintext."""

    def sql_table(**kwargs):
        raise AssertionError("the source was built")

    with pytest.raises(ValidationError, match="source URI's 'sslmode'"):
        SqlSourceRouter(table_builder=sql_table).dlt_source(
            f"cratedb://u:p@localhost:4200/?sslmode={sslmode}", table
        )


@pytest.mark.parametrize("table", ["doc.widgets", "query:SELECT 1 AS id"])
@pytest.mark.parametrize(
    ("sslmode", "ssl"),
    [
        ("disable", "false"),
        ("allow", "false"),
        ("prefer", "false"),
        ("require", "true"),
        ("verify-ca", "true"),
        ("VERIFY-FULL", "true"),
    ],
)
def test_a_cratedb_sslmode_turns_tls_on_from_require(table, sslmode, ssl):
    """CrateDB's HTTP client cannot negotiate, so `allow` and `prefer` stay without."""
    captured = []

    def sql_table(credentials: ConnectionStringCredentials, **kwargs):
        captured.append(credentials.to_url().query)
        return dlt.resource()

    SqlSourceRouter(table_builder=sql_table).dlt_source(
        f"cratedb://u:p@localhost:4200/?sslmode={sslmode}", table
    )
    assert captured == [{"ssl": ssl}]


@pytest.mark.parametrize("table", ["public.widgets", "query:SELECT 1 AS id"])
def test_postgres_uri_is_rewritten_to_postgresql(table):
    """SQLAlchemy has no `postgres` dialect, so the router spells the scheme out."""
    captured = []

    def sql_table(credentials: ConnectionStringCredentials, **kwargs):
        captured.append(credentials.to_url())
        return dlt.resource()

    # The query value repeats the scheme, so a rewrite of more than the prefix shows.
    rest = (
        "://user:p%40ss%3A%2F%2F@db.example.org:5433/shop"
        "?sslmode=require&application_name=postgres://worker"
    )
    source = SqlSourceRouter(table_builder=sql_table)
    for scheme in ("postgres", "postgresql"):
        source.dlt_source(f"{scheme}{rest}", table)

    rewritten, canonical = captured
    assert rewritten == canonical
    assert rewritten.drivername == "postgresql"
    assert rewritten.query["application_name"] == "postgres://worker"


class MongoDbSourceTest(unittest.TestCase):
    def test_sql_source_requires_two_fields_in_table(self):
        source = MongoDbSource()
        with pytest.raises(ValueError):
            uri = "mongodb://my-project"
            source.dlt_source(uri, "onetable")

    def test_table_instance_is_created(self):
        uri = "mongodb://my-project"
        table = "schema.table"

        # monkey patch the mongo function
        def mongo(
            connection_url,
            database,
            collection,
            incremental,
            parallel,
            data_item_format,
        ):
            self.assertEqual(connection_url, uri)
            self.assertEqual(database, "schema")
            self.assertEqual(collection, "table")
            self.assertIsNone(incremental)
            self.assertEqual(data_item_format, "object")
            return dlt.resource()

        source = MongoDbSource(table_builder=mongo)
        res = source.dlt_source(uri, table)
        self.assertIsNotNone(res)

    def test_table_instance_is_created_with_incremental(self):
        uri = "mongodb://my-project"
        table = "schema.table"
        incremental_key = "id"

        # monkey patch the mongo function
        def mongo(
            connection_url,
            database,
            collection,
            incremental,
            parallel,
            data_item_format,
        ):
            self.assertEqual(connection_url, uri)
            self.assertEqual(database, "schema")
            self.assertEqual(collection, "table")
            self.assertIsInstance(incremental, dlt.sources.incremental)
            self.assertEqual(incremental.cursor_path, incremental_key)
            self.assertEqual(data_item_format, "object")
            return dlt.resource()

        source = MongoDbSource(table_builder=mongo)
        res = source.dlt_source(uri, table, incremental_key=incremental_key)
        self.assertIsNotNone(res)

    def test_dotted_collection_name_keeps_everything_after_database(self):
        captured = {}

        def mongo(**kwargs):
            captured.update(kwargs)
            return dlt.resource()

        source = MongoDbSource(table_builder=mongo)
        source.dlt_source("mongodb://localhost", "db.audit.2026")

        self.assertEqual(captured["database"], "db")
        self.assertEqual(captured["collection"], "audit.2026")


class GoogleSheetsSourceTest(unittest.TestCase):
    def test_dotted_sheet_name_remains_in_the_a1_range(self):
        captured = {}

        def google_spreadsheet(**kwargs):
            captured.update(kwargs)
            return dlt.resource()

        source = GoogleSheetsSource(table_builder=google_spreadsheet)
        source.dlt_source(
            "gsheets://?credentials_base64=e30=",
            "spreadsheet_id.'Q3.2026'!A1:D5",
        )

        self.assertEqual(captured["spreadsheet_url_or_id"], "spreadsheet_id")
        self.assertEqual(captured["range_names"], ["'Q3.2026'!A1:D5"])


class CouchbaseSourceTest(unittest.TestCase):
    def test_preserves_sdk_query_params_and_strips_ssl_flag(self):
        captured = {}

        class DummyResource:
            max_table_nesting = None

        def couchbase_collection(**kwargs):
            captured.update(kwargs)
            return DummyResource()

        source = CouchbaseSource(table_builder=couchbase_collection)
        res = source.dlt_source(
            "couchbase://Administrator:password@localhost:33083?network=external&ssl=false",
            "test_bucket._default._default",
        )

        self.assertIsNotNone(res)
        self.assertEqual(
            captured["connection_string"],
            "couchbase://localhost:33083?network=external",
        )
        self.assertEqual(captured["username"], "Administrator")
        self.assertEqual(captured["password"], "password")
        self.assertEqual(captured["bucket"], "test_bucket")
        self.assertEqual(captured["scope"], "_default")
        self.assertEqual(captured["collection"], "_default")

    def test_ssl_true_upgrades_scheme_without_leaking_ssl_query_param(self):
        captured = {}

        class DummyResource:
            max_table_nesting = None

        def couchbase_collection(**kwargs):
            captured.update(kwargs)
            return DummyResource()

        source = CouchbaseSource(table_builder=couchbase_collection)
        source.dlt_source(
            "couchbase://Administrator:password@localhost:33083?ssl=true&network=external",
            "test_bucket._default._default",
        )

        self.assertEqual(
            captured["connection_string"],
            "couchbases://localhost:33083?network=external",
        )

    def test_bucket_from_uri_defaults_a_two_part_table_name(self):
        captured = {}

        class DummyResource:
            max_table_nesting = None

        def couchbase_collection(**kwargs):
            captured.update(kwargs)
            return DummyResource()

        source = CouchbaseSource(table_builder=couchbase_collection)
        source.dlt_source(
            "couchbase://Administrator:password@localhost:33083/test_bucket",
            "inventory.airport",
        )

        self.assertEqual(captured["bucket"], "test_bucket")
        self.assertEqual(captured["scope"], "inventory")
        self.assertEqual(captured["collection"], "airport")


@pytest.fixture(scope="function")
def monkeypatch_provider(request, monkeypatch):
    """
    Provide a pytest fixture to a unittest-based class.
    """
    request.cls.monkeypatch = monkeypatch


@pytest.fixture(scope="class")
def monkeymodule(request):
    """
    Enable patching a function at module scope.
    https://stackoverflow.com/a/74659732
    """
    with pytest.MonkeyPatch.context() as mp:
        request.cls.monkeymodule = mp


@pytest.mark.usefixtures("monkeypatch_provider")
# @pytest.mark.usefixtures("monkeymodule")
class AdjustSourceTest(unittest.TestCase):
    monkeypatch: Any
    # monkeymodule: Any

    def test_table_instance_is_created(self):
        uri = "adjust://?api_key=my-api-key"
        table = "creatives"

        # monkey patch the adjust function
        @dlt.source(max_table_nesting=0)
        def adjust(
            start_date, end_date, api_key, dimensions, metrics, merge_key, filters
        ):
            self.assertEqual(api_key, "my-api-key")
            self.assertIsNone(dimensions)
            self.assertIsNone(metrics)
            self.assertIsNone(merge_key)
            self.assertEqual(filters, {})

            # ensure the lookback days is 30
            self.assertEqual(
                start_date,
                pendulum.datetime(2024, 10, 6).replace(
                    hour=0, minute=0, second=0, microsecond=0
                ),
            )
            self.assertEqual(end_date, pendulum.datetime(2024, 11, 12))

            def creatives():
                return dlt.resource()

            return creatives

        self.monkeypatch.setattr(
            omniload.source.adjust.adapter, "adjust_source", adjust
        )
        source = AdjustSource()
        res = source.dlt_source(
            uri, table, interval_start="2024-11-05", interval_end="2024-11-12"
        )
        self.assertIsNotNone(res)

    def test_custom_table_with_dimensions_and_metrics(self):
        uri = "adjust://?api_key=my-api-key"
        table = "custom:hour,day:impressions,cost"

        # monkey patch the adjust function
        @dlt.source(max_table_nesting=0)
        def adjust(
            start_date, end_date, api_key, dimensions, metrics, merge_key, filters
        ):
            self.assertEqual(api_key, "my-api-key")
            self.assertEqual(dimensions, ["hour", "day"])
            self.assertEqual(metrics, ["impressions", "cost"])
            self.assertIsNone(merge_key)
            self.assertEqual(filters, {})

            def custom():
                return dlt.resource()

            return custom

        self.monkeypatch.setattr(
            omniload.source.adjust.adapter, "adjust_source", adjust
        )
        source = AdjustSource()
        res = source.dlt_source(uri, table)
        self.assertIsNotNone(res)

    def test_custom_table_with_dimensions_and_metrics_and_filters(self):
        uri = "adjust://?api_key=my-api-key"
        table = "custom:hour,day:impressions,cost:campaign=campaign1,campaign2,key1=value1,key2=value2"

        # monkey patch the adjust function
        @dlt.source(max_table_nesting=0)
        def adjust(
            start_date, end_date, api_key, dimensions, metrics, merge_key, filters
        ):
            self.assertEqual(api_key, "my-api-key")
            self.assertEqual(dimensions, ["hour", "day"])
            self.assertEqual(metrics, ["impressions", "cost"])
            self.assertIsNone(merge_key)
            self.assertEqual(
                filters,
                {
                    "campaign": ["campaign1", "campaign2"],
                    "key1": "value1",
                    "key2": "value2",
                },
            )

            def custom():
                return dlt.resource()

            return custom

        self.monkeypatch.setattr(
            omniload.source.adjust.adapter, "adjust_source", adjust
        )
        source = AdjustSource()
        res = source.dlt_source(uri, table)
        self.assertIsNotNone(res)


class FluxxSourceTest(unittest.TestCase):
    def test_rejects_uri_with_embedded_scheme(self):
        source = FluxxSource()

        uris = [
            "fluxx://https://acme.fluxx.io?client_id=xxx&client_secret=xxx",
            "fluxx://http://acme.fluxx.io?client_id=xxx&client_secret=xxx",
        ]

        for uri in uris:
            with self.assertRaises(ValueError) as exc_info:
                source.dlt_source(uri, "grant_request")

            self.assertIn("Invalid Fluxx URI format", str(exc_info.exception))


@pytest.mark.parametrize(
    ("source_path", "uri", "table", "resource"),
    [
        (
            "omniload.source.adjust.api.AdjustSource",
            "adjust://?api_key=x",
            "campaigns",
            "campaigns",
        ),
        (
            "omniload.source.adjust.api.AdjustSource",
            "adjust://?api_key=x",
            "custom:day,clicks:installs",
            "custom",
        ),
        (
            "omniload.source.adjust.api.AdjustSource",
            "adjust://?api_key=x",
            "events",
            None,
        ),
        (
            "omniload.source.indeed.api.IndeedSource",
            "indeed://?client_id=a&client_secret=b&employer_id=c",
            "campaign_stats",
            "campaign_stats",
        ),
        (
            "omniload.source.indeed.api.IndeedSource",
            "indeed://?client_id=a&client_secret=b&employer_id=c",
            "traffic_stats",
            "traffic_stats",
        ),
        (
            "omniload.source.indeed.api.IndeedSource",
            "indeed://?client_id=a&client_secret=b&employer_id=c",
            "campaigns",
            None,
        ),
        (
            "omniload.source.google_analytics.api.GoogleAnalyticsSource",
            "google_analytics://",
            "custom:date,country:users",
            "custom",
        ),
        (
            "omniload.source.google_analytics.api.GoogleAnalyticsSource",
            "google_analytics://",
            "realtime:country:activeUsers",
            "realtime",
        ),
        (
            "omniload.source.google_analytics.api.GoogleAnalyticsSource",
            "google_analytics://",
            "unknown",
            None,
        ),
        (
            "omniload.source.applovin.api.AppLovinSource",
            "applovin://?api_key=x",
            "publisher-report",
            "publisher-report",
        ),
        (
            "omniload.source.applovin.api.AppLovinSource",
            "applovin://?api_key=x",
            "custom:report:advertiser:day",
            "custom_report",
        ),
        (
            "omniload.source.applovin.api.AppLovinSource",
            "applovin://?api_key=x",
            "unknown",
            None,
        ),
        (
            "omniload.source.facebook_ads.api.FacebookAdsSource",
            "facebook_ads://?access_token=x",
            "facebook_insights",
            "facebook_insights",
        ),
        (
            "omniload.source.facebook_ads.api.FacebookAdsSource",
            "facebook_ads://?access_token=x",
            "facebook_insights:country",
            "facebook_insights",
        ),
        (
            "omniload.source.facebook_ads.api.FacebookAdsSource",
            "facebook_ads://?access_token=x",
            "facebook_insights_with_account_ids:1,2",
            "facebook_insights",
        ),
        (
            "omniload.source.facebook_ads.api.FacebookAdsSource",
            "facebook_ads://?access_token=x",
            "campaigns",
            None,
        ),
        (
            "omniload.source.appsflyer.api.AppsflyerSource",
            "appsflyer://?api_key=x",
            "campaigns",
            "campaigns",
        ),
        (
            "omniload.source.appsflyer.api.AppsflyerSource",
            "appsflyer://?api_key=x",
            "creatives",
            "creatives",
        ),
        (
            "omniload.source.appsflyer.api.AppsflyerSource",
            "appsflyer://?api_key=x",
            "custom:a:b",
            None,
        ),
        (
            "omniload.source.applovin_max.api.ApplovinMaxSource",
            "applovinmax://?api_key=x",
            "user_ad_revenue:app1",
            "user_ad_revenue",
        ),
        (
            "omniload.source.applovin_max.api.ApplovinMaxSource",
            "applovinmax://?api_key=x",
            "other:app1",
            None,
        ),
    ],
)
def test_declared_merge_key_resource(source_path, uri, table, resource):
    import importlib

    module_path, class_name = source_path.rsplit(".", 1)
    source = getattr(importlib.import_module(module_path), class_name)()
    assert source.declared_merge_key_resource(uri, table) == resource


def test_google_sheets_has_no_declared_merge_key():
    assert not hasattr(GoogleSheetsSource(), "declared_merge_key_resource")


def test_couchbase_default_write_disposition_is_replace(monkeypatch):
    from omniload.source.couchbase import adapter

    monkeypatch.setattr(adapter, "client_from_credentials", lambda *a: object())
    resource = adapter.couchbase_collection(
        connection_string="couchbase://localhost",
        username="u",
        password="p",  # noqa: S106
        bucket="b",
        scope="s",
        collection="c",
    )
    assert resource.write_disposition == "replace"


def test_couchbase_default_load_does_not_build_a_missing_schema(tmp_path, monkeypatch):
    from omniload import run_ingest
    from omniload.source.couchbase import adapter

    def fetch_documents(**_kwargs):
        yield [{"id": 1, "name": "Alice"}]

    monkeypatch.setattr(adapter, "client_from_credentials", lambda *a: object())
    monkeypatch.setattr(adapter, "fetch_documents", fetch_documents)
    run_ingest(
        source_uri="couchbase://user:pass@localhost/bucket",
        source_table="scope.collection",
        dest_uri=f"duckdb:///{tmp_path / 'warehouse.duckdb'}",
        dest_table="out.rows",
        progress="log",
    )
