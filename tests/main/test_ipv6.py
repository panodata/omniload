"""IPv6 addressing coverage for URI-based connectors and helpers."""

import sys
import types
from types import SimpleNamespace
from urllib.parse import urlparse

import dlt
import pytest

from omniload.core.router import SqlSourceRouter
from omniload.source.dynamodb.api import DynamoDBSource
from omniload.source.elasticsearch.api import ElasticsearchSource
from omniload.source.influxdb.api import InfluxDBSource
from omniload.target.elasticsearch.api import ElasticsearchDestination
from omniload.util.auth import get_databricks_oauth_token
from omniload.util.network import host_for_url


@pytest.mark.parametrize(
    ("host", "expected"),
    [
        ("db.example.org", "db.example.org"),
        ("192.0.2.1", "192.0.2.1"),
        ("2001:db8::1", "[2001:db8::1]"),
        ("[2001:db8::1]", "[2001:db8::1]"),
    ],
)
def test_host_for_url_brackets_only_bare_ipv6_literals(host, expected):
    assert host_for_url(host) == expected


def test_influxdb_source_brackets_an_ipv6_host(monkeypatch):
    captured = {}

    def fake_source(**kwargs):
        captured.update(kwargs)
        return SimpleNamespace(with_resources=lambda table: table)

    monkeypatch.setattr("omniload.source.influxdb.adapter.influxdb_source", fake_source)
    InfluxDBSource().dlt_source(
        "influxdb://[2001:db8::1]:8086"
        "?token=secret&org=my-org&bucket=metrics&secure=false",
        "cpu",
    )

    assert captured["host"] == "http://[2001:db8::1]:8086"


def test_elasticsearch_source_keeps_the_bracketed_ipv6_host(monkeypatch):
    captured = {}

    def fake_source(**kwargs):
        captured.update(kwargs)
        return SimpleNamespace(with_resources=lambda table: table)

    monkeypatch.setattr(
        "omniload.source.elasticsearch.adapter.elasticsearch_source", fake_source
    )
    ElasticsearchSource().dlt_source(
        "elasticsearch://elastic:changeme@[2001:db8::1]:9200"
        "?secure=false&verify_certs=false",
        "index",
    )

    assert captured["connection_url"] == "http://elastic:changeme@[2001:db8::1]:9200"


def test_elasticsearch_destination_brackets_an_ipv6_host(monkeypatch):
    captured = {}

    def fake_insert(**kwargs):
        captured.update(kwargs)
        return "destination"

    monkeypatch.setattr(
        "omniload.target.elasticsearch.adapter.elasticsearch_insert", fake_insert
    )
    result = ElasticsearchDestination().dlt_dest(
        "elasticsearch://elastic:changeme@[2001:db8::1]:9200?secure=false"
    )

    assert result == "destination"
    assert (
        captured["connection_string"]
        == "elasticsearch://elastic:changeme@[2001:db8::1]:9200?secure=false"
    )


def test_dynamodb_endpoint_url_keeps_a_bracketed_ipv6_host():
    source = DynamoDBSource()

    assert (
        source.get_endpoint_url(
            urlparse("dynamodb://[2001:db8::1]:8000?region=us-east-1")
        )
        == "http://[2001:db8::1]:8000"
    )
    assert (
        source.get_endpoint_url(urlparse("dynamodb://dynamodb.us-east-1.amazonaws.com"))
        == "https://dynamodb.us-east-1.amazonaws.com"
    )


def test_databricks_oauth_token_url_brackets_an_ipv6_host(monkeypatch):
    captured = {}

    class Response:
        def raise_for_status(self):
            pass

        def json(self):
            return {"access_token": "token"}

    def fake_post(url, **kwargs):
        captured["url"] = url
        return Response()

    monkeypatch.setattr("omniload.util.auth.requests.post", fake_post)

    assert get_databricks_oauth_token("2001:db8::1", "client", "secret") == "token"
    assert captured["url"] == "https://[2001:db8::1]/oidc/v1/token"


def test_mssql_access_token_connection_string_keeps_an_ipv6_host_bare(monkeypatch):
    captured = {}

    def fake_connect(dsn, **kwargs):
        captured["dsn"] = dsn
        return SimpleNamespace(add_output_converter=lambda *args: None)

    class FakePyodbc(types.ModuleType):
        connect = staticmethod(fake_connect)

    monkeypatch.setitem(sys.modules, "pyodbc", FakePyodbc("pyodbc"))

    def fake_create_engine(url, creator=None, **kwargs):
        captured["creator"] = creator
        return SimpleNamespace()

    import sqlalchemy

    monkeypatch.setattr(sqlalchemy, "create_engine", fake_create_engine)

    def sql_table(**kwargs):
        captured["creator"]()
        return dlt.resource()

    SqlSourceRouter(table_builder=sql_table).dlt_source(
        "mssql://user:token@[2001:db8::1]:1433/database"
        "?Authentication=ActiveDirectoryAccessToken",
        "dbo.events",
    )

    assert "SERVER=2001:db8::1,1433" in captured["dsn"]


@pytest.mark.parametrize("scheme", ["crate", "cratedb"])
def test_cratedb_source_passes_bracketed_ipv6_server_to_dialect(scheme):
    captured = {}

    def sql_table(credentials, **kwargs):
        captured["uri"] = credentials.to_url()
        return dlt.resource()

    SqlSourceRouter(table_builder=sql_table).dlt_source(
        f"{scheme}://crate@[2001:db8::1]:4200/", "doc.widgets"
    )

    from sqlalchemy.engine import make_url

    url = make_url(captured["uri"])
    _, connect_kwargs = url.get_dialect()().create_connect_args(url)
    assert connect_kwargs["servers"] == "[2001:db8::1]:4200"
