"""SQL source router rewrites and validation errors without connecting."""

import builtins
import sys
import types
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest

import omniload.core.router as router
from omniload.core.router import SqlSourceRouter


def _capture_builder(captured):
    def sql_table(credentials, **kwargs):
        captured["credentials"] = credentials
        return SimpleNamespace(columns={})

    return sql_table


@pytest.fixture
def captured_uri(monkeypatch):
    captured = {}
    monkeypatch.setattr(
        router,
        "ConnectionStringCredentials",
        lambda uri: SimpleNamespace(uri=uri),
    )
    return captured


def test_motherduck_uri_requires_a_token():
    with pytest.raises(ValueError, match="Token is required for MotherDuck"):
        SqlSourceRouter(table_builder=lambda **kwargs: None).dlt_source(
            "md://analytics", ""
        )


def test_mysql_uri_rewrites_to_the_pymysql_driver(captured_uri):
    router_instance = SqlSourceRouter(table_builder=_capture_builder(captured_uri))

    router_instance.dlt_source("mysql://user:pass@host/db", "")

    assert captured_uri["credentials"].uri == "mysql+pymysql://user:pass@host/db"


def test_databricks_oauth_requires_a_hostname(monkeypatch):
    with pytest.raises(ValueError, match="Databricks URI must include a server"):
        SqlSourceRouter(table_builder=lambda **kwargs: None).dlt_source(
            "databricks://?client_id=id&client_secret=secret", ""
        )


def test_oracle_without_oracledb_is_left_for_the_driver(captured_uri, monkeypatch):
    real_import = builtins.__import__

    def fake_import(name, *args, **kwargs):
        if name == "oracledb":
            raise ImportError("no oracledb")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", fake_import)
    router_instance = SqlSourceRouter(table_builder=_capture_builder(captured_uri))

    router_instance.dlt_source("oracle://user:pass@host/db", "")

    assert captured_uri["credentials"].uri == "oracle://user:pass@host/db"


def test_snowflake_private_key_is_decoded_and_passphrase_removed(
    captured_uri, monkeypatch
):
    import dlt.common.libs.cryptography as crypto

    monkeypatch.setattr(
        crypto, "decode_private_key", lambda key, passphrase: b"decoded"
    )
    router_instance = SqlSourceRouter(table_builder=_capture_builder(captured_uri))

    router_instance.dlt_source(
        "snowflake://user:pw@account/db"
        "?private_key=encoded&private_key_passphrase=pass",
        "",
    )

    query = parse_qs(urlsplit(captured_uri["credentials"].uri).query)
    assert query["private_key"] == ["ZGVjb2RlZA=="]
    assert "private_key_passphrase" not in query


def test_clickhouse_uri_rewrites_to_native_with_tls(captured_uri):
    router_instance = SqlSourceRouter(table_builder=_capture_builder(captured_uri))

    router_instance.dlt_source("clickhouse://user:pw@host:8123/db?http_port=8123", "")

    parsed = urlsplit(captured_uri["credentials"].uri)
    assert parsed.scheme == "clickhouse+native"
    assert parse_qs(parsed.query) == {"secure": ["1"]}


def test_db2_uri_rewrites_to_ibm_db(captured_uri):
    router_instance = SqlSourceRouter(table_builder=_capture_builder(captured_uri))

    router_instance.dlt_source("db2://user:pw@host/db", "")

    assert captured_uri["credentials"].uri == "db2+ibm_db://user:pw@host/db"


def test_spanner_requires_identifiers_and_credentials():
    router_instance = SqlSourceRouter(table_builder=lambda **kwargs: None)

    with pytest.raises(ValueError, match="project_id, instance_id and database"):
        router_instance.dlt_source("spanner://?project_id=project", "events")

    with pytest.raises(ValueError, match="credentials_path or credentials_base64"):
        router_instance.dlt_source(
            "spanner://?project_id=project&instance_id=instance&database=database",
            "events",
        )


def test_query_table_rejects_sql_limit():
    with pytest.raises(ValueError, match="sql_limit is not supported"):
        SqlSourceRouter(table_builder=lambda **kwargs: None).dlt_source(
            "sqlite:///source.db", "query:SELECT 1", sql_limit=1
        )


def test_mssql_access_token_passes_extra_connection_parameters(monkeypatch):
    captured = {}

    def fake_connect(dsn, **kwargs):
        captured["dsn"] = dsn
        return SimpleNamespace(add_output_converter=lambda *args: None)

    class FakePyodbc(types.ModuleType):
        connect = staticmethod(fake_connect)

    monkeypatch.setitem(sys.modules, "pyodbc", FakePyodbc("pyodbc"))

    import sqlalchemy

    def fake_create_engine(url, creator=None, **kwargs):
        captured["creator"] = creator
        return SimpleNamespace()

    monkeypatch.setattr(sqlalchemy, "create_engine", fake_create_engine)

    def sql_table(**kwargs):
        return SimpleNamespace(columns={})

    SqlSourceRouter(table_builder=sql_table).dlt_source(
        "mssql://user:token@host:1433/database"
        "?Authentication=ActiveDirectoryAccessToken&Encrypt=yes",
        "dbo.events",
    )

    captured["creator"]()
    assert "ENCRYPT=yes" in captured["dsn"]
