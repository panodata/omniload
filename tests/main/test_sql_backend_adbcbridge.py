"""The ``adbcbridge`` SQL backend: option plumbing and ODBC string derivation.

Docker-free. The loader is exercised here with ``adbcbridge`` stubbed, and against
real databases in ``tests/warehouse/db/test_adbcbridge.py``.
"""

import datetime as dt
import sys
import types
from decimal import Decimal

import pyarrow as pa
import pytest
import sqlalchemy
from dlt.common.schema.typing import TColumnSchema
from dlt.sources.sql_database.helpers import get_table_loader_class
from sqlalchemy.dialects import mssql, postgresql

from omniload import ValidationError, run_ingest
from omniload.core.router import SqlSourceRouter
from omniload.model import SqlBackend
from omniload.source.sql_database.adbcbridge import (
    BACKEND_NAME,
    AdbcBridgeTableLoader,
    odbc_uri_from_url,
    register,
)
from omniload.source.sql_database.psqlodbc import _type_from_name


@pytest.fixture(autouse=True)
def _no_pgsslmode(monkeypatch):
    """The derived string reads libpq's environment, which the host may set."""
    monkeypatch.delenv("PGSSLMODE", raising=False)
    # The CrateDB client's CAs, and libpq's, which the derivation reads.
    monkeypatch.delenv("REQUESTS_CA_BUNDLE", raising=False)
    monkeypatch.delenv("PGSSLROOTCERT", raising=False)


def test_backend_is_a_cli_choice():
    assert SqlBackend("adbcbridge") is SqlBackend.adbcbridge


@pytest.mark.parametrize(
    ("uri", "expected"),
    [
        (
            "postgresql://user:secret@db.example.org:5433/shop?sslmode=require",
            "Driver={PostgreSQL Unicode};Server=db.example.org;Port=5433;"
            "Database=shop;Uid=user;SSLmode=require;Pwd=secret;LFConversion=0;",
        ),
        (
            "postgres://user@localhost/shop",
            "Driver={PostgreSQL Unicode};Server=localhost;Port=5432;Database=shop;"
            "Uid=user;SSLmode=prefer;LFConversion=0;",
        ),
        # CrateDB URIs name the HTTP port; the ODBC route is the PostgreSQL wire
        # protocol on 5432.
        (
            "crate://crate@localhost:4200/",
            "Driver={PostgreSQL Unicode};Server=localhost;Port=5432;Database=doc;"
            "Uid=crate;SSLmode=prefer;LFConversion=0;",
        ),
        (
            "crate://admin:pw@cluster.example.net:15432/?ssl=true",
            "Driver={PostgreSQL Unicode};Server=cluster.example.net;Port=15432;"
            "Database=doc;Uid=admin;SSLmode=verify-full;pqopt={sslrootcert='system'};"
            "Pwd=pw;LFConversion=0;",
        ),
        (
            "mssql://sa:pw@sql.example.org:1433/master"
            "?driver=ODBC+Driver+18+for+SQL+Server&TrustServerCertificate=yes",
            "Driver={ODBC Driver 18 for SQL Server};Server=sql.example.org,1433;"
            "Database=master;Uid=sa;Pwd=pw;TrustServerCertificate=yes;",
        ),
        (
            "mysql+pymysql://root:pw@localhost:3307/shop",
            "Driver={MySQL ODBC 9.4 Unicode Driver};Server=localhost;Port=3307;"
            "Database=shop;User=root;Password=pw;",
        ),
        # IPv6 literals are unbracketed for PostgreSQL and MySQL, whose Server
        # fields take the bare address.
        (
            "postgresql://user:secret@[2001:db8::1]:5433/shop",
            "Driver={PostgreSQL Unicode};Server=2001:db8::1;Port=5433;"
            "Database=shop;Uid=user;SSLmode=prefer;Pwd=secret;LFConversion=0;",
        ),
        (
            "mysql+pymysql://root:pw@[2001:db8::1]:3307/shop",
            "Driver={MySQL ODBC 9.4 Unicode Driver};Server=2001:db8::1;Port=3307;"
            "Database=shop;User=root;Password=pw;",
        ),
    ],
)
def test_odbc_uri_is_derived_from_the_source_uri(uri, expected):
    assert odbc_uri_from_url(uri) == expected


def test_driver_name_can_be_overridden_per_family(monkeypatch):
    monkeypatch.setenv("OMNILOAD_ODBC_DRIVER_POSTGRESQL", "/opt/odbc/psqlodbcw.so")
    assert odbc_uri_from_url("postgresql://u@h/d").startswith(
        "Driver={/opt/odbc/psqlodbcw.so};"
    )


def test_a_value_carrying_the_separator_is_braced():
    uri = odbc_uri_from_url("postgresql://u:p%3Bq@h/d")
    assert "Pwd={p;q};" in uri


@pytest.mark.parametrize(
    ("password", "expected"),
    [
        ("p}q", "{p}}q}"),
        ("}", "{}}}"),
        ("{pq}", "{{pq}}}"),
        ("{pq", "{{pq}"),
        ("a};b", "{a}};b}"),
        (" p=q@ ", " p=q@ "),
    ],
)
@pytest.mark.parametrize("scheme", ["crate", "mssql", "mysql", "postgresql"])
def test_a_password_in_braces_doubles_the_closing_one(scheme, password, expected):
    url = sqlalchemy.URL.create(scheme, "u", password, "h", database="d")
    assert f"={expected};" in odbc_uri_from_url(url)


@pytest.mark.parametrize(
    ("scheme", "expected"),
    [("postgresql", "Pwd={p%41+q};"), ("mssql", "Pwd=p%41+q;")],
)
def test_a_password_psqlodbc_would_decode_is_braced(scheme, expected):
    """psqlodbc URL-decodes a password outside braces, and no other driver does."""
    url = sqlalchemy.URL.create(scheme, "u", "p%41+q", "h", database="d")
    assert expected in odbc_uri_from_url(url)


@pytest.mark.parametrize(
    ("scheme", "name", "expected"),
    [
        ("mssql", "a}b", "{a}}b}"),
        ("mssql", "{ab}", "{{ab}}}"),
        # psqlodbc takes a name as it stands, unless it is in braces.
        ("postgresql", "a}b", "a}b"),
        ("postgresql", "a{b}", "a{b}"),
        ("crate", "a{b", "a{b"),
    ],
)
def test_a_user_or_database_name_is_quoted_as_the_driver_reads_it(
    scheme, name, expected
):
    uri = odbc_uri_from_url(sqlalchemy.URL.create(scheme, name, "p", "h", database="d"))
    assert f"Uid={expected};" in uri
    uri = odbc_uri_from_url(sqlalchemy.URL.create(scheme, "u", "p", "h", database=name))
    assert f"Database={expected};" in uri


@pytest.mark.parametrize("name", ["a;b", "{ab}", "{a}b", "{ab", "{a;b"])
@pytest.mark.parametrize("scheme", ["postgresql", "crate"])
def test_a_name_psqlodbc_cannot_be_given_is_refused(scheme, name):
    """It would connect as another user, or fail on a garbled string."""
    for url in (
        sqlalchemy.URL.create(scheme, name, "p", "h", database="d"),
        sqlalchemy.URL.create(scheme, "u", "p", "h", database=name),
    ):
        with pytest.raises(ValidationError, match="psqlodbc cannot be given"):
            odbc_uri_from_url(url)


@pytest.mark.parametrize(
    ("uri", "mode"),
    [
        # libpq's own default: TLS where the server offers it.
        ("postgresql://u@h/d", "prefer"),
        ("postgresql://u@h/d?sslmode=disable", "disable"),
        ("postgresql://u@h/d?sslmode=verify-full", "verify-full"),
        ("crate://u@h/", "prefer"),
        ("crate://u@h/?ssl=false", "prefer"),
        ("crate://u@h/?ssl=true", "verify-full"),
        # libpq reads the modes of `crate+psycopg://` itself.
        ("crate+psycopg://u@h/d?sslmode=prefer", "prefer"),
        ("crate+psycopg://u@h/d?sslmode=verify-ca", "verify-ca"),
        # The dialect lets a `sslmode` of its own win over `ssl`.
        ("crate://u@h/?ssl=true&sslmode=require", "require"),
        ("crate://u@h/?ssl=true&sslmode=disable", "disable"),
        ("crate://u@h/?ssl=true&sslmode=prefer", "require"),
    ],
)
def test_tls_is_asked_for_as_the_source_uri_asks_for_it(uri, mode):
    assert f";SSLmode={mode};" in odbc_uri_from_url(uri)


@pytest.mark.parametrize(
    ("sslmode", "mode"),
    [
        ("disable", "disable"),
        ("allow", "require"),
        ("prefer", "require"),
        ("require", "require"),
        ("verify-ca", "verify-full"),
        ("verify-full", "verify-full"),
    ],
)
def test_a_crate_uri_asks_for_the_tls_its_dialect_does(monkeypatch, sslmode, mode):
    """Over HTTPS, its client checks the certificate and the host name, or neither."""
    url = sqlalchemy.make_url(f"crate://u@h/?sslmode={sslmode}")
    dialect = sqlalchemy.create_engine(url).dialect
    client = {}
    monkeypatch.setattr(dialect.dbapi, "connect", client.update)
    dialect.connect(**dialect.create_connect_args(url)[1])
    assert client["servers"][0].startswith("https://") == (mode != "disable")
    assert client.get("verify_ssl_cert", False) == (mode == "verify-full")
    assert f";SSLmode={mode};" in odbc_uri_from_url(url)


@pytest.mark.parametrize(
    ("uri", "mode"),
    [
        ("postgresql://u@h/d", "verify-full"),
        ("postgresql://u@h/d?sslmode=disable", "disable"),
        ("crate://u@h/", "verify-full"),
        # `ssl=true` is `verify-full`, whatever PGSSLMODE says.
        ("crate://u@h/?ssl=true", "verify-full"),
        ("crate://u@h/?sslmode=allow", "require"),
    ],
)
def test_pgsslmode_applies_where_the_uri_names_no_tls(monkeypatch, uri, mode):
    """As with libpq, the environment fills in what the URI leaves out."""
    monkeypatch.setenv("PGSSLMODE", "verify-full")
    assert f";SSLmode={mode};" in odbc_uri_from_url(uri)


@pytest.mark.parametrize("pgsslmode", ["verify-ca", "require", "prefer", "disable"])
@pytest.mark.parametrize("verify", ["", "&verify_ssl_cert=false", "&verify_ssl_cert=0"])
def test_cratedb_ssl_true_checks_the_certificate_as_its_client_does(
    monkeypatch, pgsslmode, verify
):
    """The client checks the certificate and the host name, whatever PGSSLMODE says.

    `verify_ssl_cert` reaches it from a URI as text, which it takes as true.
    """
    monkeypatch.setenv("PGSSLMODE", pgsslmode)
    derived = odbc_uri_from_url(f"crate://u@h/?ssl=true{verify}")
    assert ";SSLmode=verify-full;pqopt={sslrootcert='system'};" in derived


@pytest.mark.parametrize(
    ("uri", "bundle", "expected"),
    [
        ("crate://u@h/?ssl=true&ca_cert=/ca.pem", None, "/ca.pem"),
        ("crate://u@h/?ssl=true&ca_cert=/ca.pem", "/bundle.pem", "/ca.pem"),
        ("crate://u@h/?ssl=true", "/bundle.pem", "/bundle.pem"),
        ("crate://u@h/?ssl=true", None, "system"),
        ("crate://u@h/?sslmode=verify-full&ca_cert=/ca.pem", None, "/ca.pem"),
        ("crate://u@h/?sslmode=verify-ca&ca_cert=/ca.pem", None, "/ca.pem"),
        ("crate://u@h/?sslmode=verify-ca", "/bundle.pem", "/bundle.pem"),
        ("crate://u@h/?sslmode=verify-ca", None, "system"),
        # Without a check, a CA would have libpq check the certificate after all.
        ("crate://u@h/?sslmode=require&ca_cert=/ca.pem", None, None),
        ("crate://u@h/?sslmode=prefer&ca_cert=/ca.pem", "/bundle.pem", None),
        ("crate://u@h/?ca_cert=/ca.pem", None, None),
        # libpq's own keywords, as psycopg takes them.
        ("crate+psycopg://u@h:5432/doc?sslmode=verify-full", "/bundle.pem", None),
        ("crate+psycopg://u@h:5432/doc?sslrootcert=/ca.pem", None, "/ca.pem"),
    ],
)
def test_cratedb_certificates_are_checked_with_the_cas_of_its_client(
    monkeypatch, uri, bundle, expected
):
    """Its `ca_cert`, else the `REQUESTS_CA_BUNDLE` it reads, else the system's."""
    if bundle:
        monkeypatch.setenv("REQUESTS_CA_BUNDLE", bundle)
    derived = odbc_uri_from_url(uri)
    if expected is None:
        assert "pqopt" not in derived
    else:
        assert f";pqopt={{sslrootcert='{expected}'}};" in derived


def test_the_system_cas_are_not_named_for_a_check_without_the_host_name(monkeypatch):
    """libpq takes `sslrootcert=system` only with `verify-full`."""
    monkeypatch.setenv("PGSSLMODE", "verify-ca")
    derived = odbc_uri_from_url("crate://u@h/")
    assert ";SSLmode=verify-ca;" in derived
    assert "pqopt" not in derived


@pytest.mark.parametrize(
    ("query", "pqopt"),
    [
        ("gssencmode=require", "gssencmode='require'"),
        ("channel_binding=require", "channel_binding='require'"),
        (
            "sslmode=verify-full&sslrootcert=/ca.pem&sslcrl=/crl.pem",
            "sslcrl='/crl.pem' sslrootcert='/ca.pem'",
        ),
        (
            "sslcert=/c.pem&sslkey=/k.pem&sslpassword=pw",
            "sslcert='/c.pem' sslkey='/k.pem' sslpassword='pw'",
        ),
        (
            "require_auth=scram-sha-256&krbsrvname=pg&gsslib=gssapi",
            "gsslib='gssapi' krbsrvname='pg' require_auth='scram-sha-256'",
        ),
        ("ssl_min_protocol_version=TLSv1.3", "ssl_min_protocol_version='TLSv1.3'"),
        (
            "passfile=/pgpass&requirepeer=postgres",
            "passfile='/pgpass' requirepeer='postgres'",
        ),
        # Quoted as libpq reads it, in the braces psqlodbc does not URL-decode.
        (
            "sslrootcert=/a%20b/it's%5Cx%7Dy%2B.pem",
            r"sslrootcert='/a b/it\'s\\x}}y+.pem'",
        ),
    ],
)
@pytest.mark.parametrize(
    "scheme", ["postgresql", "postgresql+psycopg", "crate+psycopg", "postgres"]
)
def test_libpq_keywords_for_tls_and_signing_in_reach_its_libpq(scheme, query, pqopt):
    """psqlodbc hands its `pqopt` to libpq, which reads them as psycopg's does."""
    derived = odbc_uri_from_url(f"{scheme}://u@h:5432/d?{query}")
    assert f";pqopt={{{pqopt}}};" in derived


@pytest.mark.parametrize(
    ("uri", "pgsslmode", "pgsslrootcert", "mode"),
    [
        ("postgresql://u@h/d?sslrootcert=system", None, None, "verify-full"),
        ("postgresql://u@h/d", None, "system", "verify-full"),
        # As libpq, which refuses a weaker one.
        ("postgresql://u@h/d?sslrootcert=system", "require", None, "require"),
        (
            "postgresql://u@h/d?sslrootcert=system&sslmode=verify-ca",
            None,
            None,
            "verify-ca",
        ),
        ("postgresql://u@h/d?sslrootcert=/ca.pem", None, "system", "prefer"),
    ],
)
def test_the_system_cas_ask_for_verify_full_as_in_libpq(
    monkeypatch, uri, pgsslmode, pgsslrootcert, mode
):
    """libpq's default mode with `sslrootcert=system`, where psqlodbc's is `disable`."""
    if pgsslmode:
        monkeypatch.setenv("PGSSLMODE", pgsslmode)
    if pgsslrootcert:
        monkeypatch.setenv("PGSSLROOTCERT", pgsslrootcert)
    assert f";SSLmode={mode};" in odbc_uri_from_url(uri)


@pytest.mark.parametrize(
    ("uri", "keywords"),
    [
        (
            "crate://u@h/?ssl=true&cert_file=/c.pem&key_file=/k.pem",
            "'cert_file', 'key_file'",
        ),
        ("mysql://u:p@h/d?ssl_ca=/ca.pem", "'ssl_ca'"),
        (
            "mysql+pymysql://u:p@h/d?ssl_verify_cert=true&ssl_verify_identity=true",
            "'ssl_verify_cert', 'ssl_verify_identity'",
        ),
        ("mysql+pymysql://u:p@h/d?ssl_disabled=true", "'ssl_disabled'"),
        ("mysql+mysqldb://u:p@h/d?ssl_mode=VERIFY_IDENTITY", "'ssl_mode'"),
        ("mysql+mysqlconnector://u:p@h/d?tls_versions=TLSv1.3", "'tls_versions'"),
        (
            "mysql+mysqlconnector://u:p@h/d?auth_plugin=mysql_clear_password",
            "'auth_plugin'",
        ),
        ("mysql+pymysql://u:p@h/d?server_public_key=k", "'server_public_key'"),
        (
            "mysql+mysqlconnector://u:p@h/d?krb_service_principal=x",
            "'krb_service_principal'",
        ),
        ("mysql+mysqlconnector://u:p@h/d?openid_token_file=/t", "'openid_token_file'"),
        ("mariadb://u:p@h/d?ssl=true", "'ssl'"),
    ],
)
def test_tls_or_signing_in_the_string_cannot_carry_is_refused(uri, keywords):
    """The ODBC driver would connect without the protection the URI asks for."""
    with pytest.raises(
        ValidationError,
        match=f"query sets {keywords}, for TLS or for signing in.*--sql-odbc-uri",
    ):
        odbc_uri_from_url(uri)


@pytest.mark.parametrize(
    ("uri", "pgsslmode", "mode"),
    [
        ("postgresql://u@h/d?sslmode=Require", None, "require"),
        ("crate://u@h/?sslmode=VERIFY-CA", None, "verify-full"),
        ("postgresql://u@h/d", "Verify-Full", "verify-full"),
    ],
)
def test_a_tls_mode_reaches_psqlodbc_in_lower_case(monkeypatch, uri, pgsslmode, mode):
    """psqlodbc before 18.00.0007 reads a mode in any other case as `disable`."""
    if pgsslmode:
        monkeypatch.setenv("PGSSLMODE", pgsslmode)
    assert f";SSLmode={mode};" in odbc_uri_from_url(uri)


@pytest.mark.parametrize(
    ("uri", "pgsslmode", "named"),
    [
        ("postgresql://u@h/d?sslmode=on", None, "sslmode"),
        ("crate://u@h/?sslmode=verify_full", None, "sslmode"),
        ("postgresql://u@h/d", "strict", "PGSSLMODE"),
        ("crate://u@h/?ssl=true", "strict", "PGSSLMODE"),
    ],
)
def test_a_tls_mode_libpq_does_not_know_is_refused(monkeypatch, uri, pgsslmode, named):
    """psqlodbc before 18.00.0007 reads most such values as `disable`."""
    if pgsslmode:
        monkeypatch.setenv("PGSSLMODE", pgsslmode)
    with pytest.raises(ValidationError, match=named):
        odbc_uri_from_url(uri)


@pytest.mark.parametrize("ssl", ["foo", "true&ssl=false"])
def test_a_cratedb_ssl_that_is_not_a_boolean_is_refused(ssl):
    with pytest.raises(ValidationError, match="source URI's 'ssl'"):
        odbc_uri_from_url(f"crate://u@h/?ssl={ssl}")


@pytest.mark.parametrize(
    ("sslmode", "ssl", "mode"),
    [
        ("verify-full", "true", "verify-full"),
        ("Verify-Full", "true", "verify-full"),
        # The dialect's client then checks the certificate and the host name.
        ("verify-ca", "true", "verify-full"),
        ("require", "true", "verify-full"),
        ("prefer", "false", "prefer"),
        ("disable", "false", "disable"),
    ],
)
def test_a_cratedb_uri_asks_for_the_tls_its_client_checks(
    monkeypatch, sslmode, ssl, mode
):
    """The router turns `sslmode` into the dialect's `ssl`, which has no levels.

    The derived string checks what the dialect's client checks over HTTPS.
    """
    seen = {}

    def sql_table(**kwargs):
        seen.update(kwargs)
        return types.SimpleNamespace(max_table_nesting=None)

    SqlSourceRouter(table_builder=sql_table).dlt_source(
        uri=f"cratedb://u:p@db.example.org:4200/?sslmode={sslmode}",
        table="doc.t",
        sql_backend="adbcbridge",
    )
    engine = sqlalchemy.create_engine(seen["credentials"].to_url())
    assert engine.url.query == {"ssl": ssl}

    def connect(**kwargs):
        seen["connect"] = kwargs
        return _FakeConnection([])

    _stub_adbcbridge(monkeypatch, connect)
    list(_loader(engine, chunk_size=100).load_rows(seen["backend_kwargs"]))
    assert f";SSLmode={mode};" in seen["connect"].pop("uri")
    assert seen["connect"] == {"autocommit": True, "batch_size": 100}


def test_a_cratedb_uri_that_asks_for_tls_checks_with_its_ca_cert():
    """`require` turns into the dialect's `ssl=true`, which checks with `ca_cert`."""
    seen = {}

    def sql_table(**kwargs):
        seen.update(kwargs)
        return types.SimpleNamespace(max_table_nesting=None)

    SqlSourceRouter(table_builder=sql_table).dlt_source(
        uri="cratedb://u:p@db.example.org:4200/?sslmode=require&ca_cert=/ca.pem",
        table="doc.t",
        sql_backend="adbcbridge",
    )
    url = sqlalchemy.make_url(seen["credentials"].to_url())
    derived = odbc_uri_from_url(url, **seen["backend_kwargs"])
    assert ";SSLmode=verify-full;pqopt={sslrootcert='/ca.pem'};" in derived


@pytest.mark.parametrize(
    "uri",
    [
        "crate://u@[2001:db8::1]:4200/?servers=%5B2001%3Adb8%3A%3A1%5D%3A4200",
        "crate://u@[2001:db8::1]/?servers=%5B2001%3Adb8%3A%3A1%5D%3A4200",
        "crate://u@db.example.org:4200/?servers=db.example.org%3A4200",
        # The router writes the address in lower case.
        "crate://u@[2001:DB8::A]:4200/?servers=%5B2001%3Adb8%3A%3Aa%5D%3A4200",
    ],
)
def test_a_cratedb_servers_that_names_the_uri_s_own_address_is_not_refused(uri):
    """For an IPv6 host the router adds it, in brackets, for the dialect."""
    derived = odbc_uri_from_url(uri)
    host = sqlalchemy.make_url(uri).host
    assert derived.startswith(f"Driver={{PostgreSQL Unicode}};Server={host};Port=5432;")


@pytest.mark.parametrize("name", ["adbcbridge", "arrow_odbc"], ids=["bridge", "reader"])
@pytest.mark.parametrize(
    ("uri", "mode"),
    [
        ("crate://u:p@[2001:DB8::A]:4200/", "prefer"),
        ("crate://u:p@[2001:db8::a]/", "prefer"),
        ("cratedb://u:p@[2001:db8::a]:4200/", "prefer"),
        ("cratedb://u:p@[2001:db8::a]/?sslmode=verify-full", "verify-full"),
    ],
)
def test_an_ipv6_cratedb_uri_is_read_where_the_router_has_it_reflected(
    monkeypatch, name, uri, mode
):
    """The `servers` the router gives the dialect is not one the derivation refuses."""
    monkeypatch.setitem(sys.modules, name, types.ModuleType(name))
    seen = {}

    def sql_table(**kwargs):
        seen.update(kwargs)
        return types.SimpleNamespace(max_table_nesting=None)

    SqlSourceRouter(table_builder=sql_table).dlt_source(
        uri=uri, table="doc.t", sql_backend=name
    )
    url = sqlalchemy.make_url(seen["credentials"].to_url())
    assert url.query["servers"] == "[2001:db8::a]:4200"
    derived = odbc_uri_from_url(url, name, **(seen["backend_kwargs"] or {}))
    assert ";server=2001:db8::a;port=5432;" in derived.lower()
    assert f";SSLmode={mode};" in derived


def test_newlines_reach_psqlodbc_unconverted():
    """On Windows, psqlodbc turns `\\n` into `\\r\\n` unless told not to."""
    assert odbc_uri_from_url("postgresql://u@h/d").endswith(";LFConversion=0;")
    assert ";LFConversion=0;" in odbc_uri_from_url("crate://u@h/")
    assert "LFConversion" not in odbc_uri_from_url("mssql://u@h/d")


@pytest.mark.parametrize(
    ("uri", "server"),
    [
        ("postgresql://u@/d?host=db.example.org&port=6432", "db.example.org;Port=6432"),
        ("postgresql://u@/d?host=db.example.org:6432", "db.example.org;Port=6432"),
        ("postgresql://u@/d?host=db.example.org", "db.example.org;Port=5432"),
        ("postgresql://u@db.example.org/d?port=6432", "db.example.org;Port=6432"),
        ("postgresql://u@/d?host=/run/postgresql", "/run/postgresql;Port=5432"),
        # The query string wins over the authority, as SQLAlchemy reads it.
        ("postgresql://u@a.example:1/d?host=b.example&port=2", "b.example;Port=2"),
        ("postgresql://u@a.example:1/d?host=b.example:2", "b.example;Port=2"),
        ("postgresql://u@a.example:1/d?host=b.example", "b.example;Port=1"),
        ("postgresql://u@a.example:1/d?port=2", "a.example;Port=2"),
    ],
)
def test_a_host_in_the_query_string_is_where_the_driver_connects(uri, server):
    assert f";Server={server};" in odbc_uri_from_url(uri)


@pytest.mark.parametrize(
    "uri",
    [
        "postgresql://u@/d?host=a,b",
        "postgresql://u@/d?host=a:1&host=b:2",
        "postgresql://u@/d?host=a&port=1,2",
        "postgresql://u@a,b/d",
        "postgresql://u@a,b:6432/d",
    ],
)
def test_several_hosts_are_refused(uri):
    with pytest.raises(ValidationError, match="several hosts.*--sql-odbc-uri"):
        odbc_uri_from_url(uri)


@pytest.mark.parametrize(
    ("uri", "keywords"),
    [
        ("postgresql://u:p@h/d?user=admin", "'user'"),
        ("postgresql://u:p@h/d?password=other", "'password'"),
        ("postgresql://u:p@h/d?dbname=other", "'dbname'"),
        ("postgresql://u:p@h/d?user=admin&dbname=other", "'dbname', 'user'"),
        ("postgresql+psycopg2://u:p@h?database=other", "'database'"),
        ("postgresql://u:p@h/d?dsn=host%3Dother", "'dsn'"),
        ("postgresql://u:p@h/d?service=prod", "'service'"),
        ("postgresql://u:p@h/d?hostaddr=192.0.2.1", "'hostaddr'"),
        ("postgresql://u:p@h/d?options=-c%20role%3Dadmin", "'options'"),
        # The same value as the authority's is refused too: the string has no place.
        ("postgresql://u:p@h/d?user=u", "'user'"),
        ("crate://u:p@h/?username=admin&password=other", "'password', 'username'"),
        ("crate://u:p@h/?jwt_token=t", "'jwt_token'"),
        ("crate://u:p@h/?servers=other:4200", "'servers'"),
        ("crate://u:p@h:4200/?servers=h:4201", "'servers'"),
        # A URI without a host names no server of its own.
        ("crate://u@/?servers=None:4200", "'servers'"),
        (
            "crate://u@[2001:db8::1]:4200/?servers=%5B2001%3Adb8%3A%3A2%5D%3A4200",
            "'servers'",
        ),
        ("crate://u:p@h/?host=other&port=4201", "'host', 'port'"),
        ("mysql://u:p@h/d?user=admin&password=other", "'password', 'user'"),
        ("mysql://u:p@h/d?passwd=other&db=other", "'db', 'passwd'"),
        ("mysql://u:p@h/d?database=other", "'database'"),
        ("mysql://u:p@h/d?host=other&port=3307", "'host', 'port'"),
        ("mysql://u:p@h/d?unix_socket=/run/mysqld/mysqld.sock", "'unix_socket'"),
        ("mysql://u:p@h/d?read_default_file=/etc/my.cnf", "'read_default_file'"),
        ("mysql://u:p@h/d?read_default_group=other", "'read_default_group'"),
        ("mysql://u:p@h/d?option_files=/etc/my.cnf", "'option_files'"),
        ("mysql+mysqlconnector://:p@h/d?username=admin", "'username'"),
        ("mysql+mysqlconnector://u:p@h/d?password1=other", "'password1'"),
        ("mysql+mysqlconnector://u:p@h/d?dns_srv=true", "'dns_srv'"),
        ("mysql+pymysql://u:p@h/d?named_pipe=true", "'named_pipe'"),
        ("mysql://u:p@h/d?init_command=USE%20other", "'init_command'"),
        pytest.param(
            "mssql://u:p@h/d?odbc_connect=DSN%3Dother",
            "'odbc_connect'",
            id="mssql-connect-string",
        ),
        ("mssql://u:p@h:1600/d?port=1500", "'port'"),
        ("postgresql+psycopg://u:p@h/d?conninfo=hostaddr%3D192.0.2.1", "'conninfo'"),
        ("crate+psycopg://u:p@h:5432/doc?user=admin", "'user'"),
        (
            "crate+psycopg://u:p@h:5432/doc"
            "?service=x&dbname=other&database=x&conninfo=host%3Dother",
            "'conninfo', 'database', 'dbname', 'service'",
        ),
        (
            "crate+psycopg://u:p@h:5432/doc?hostaddr=192.0.2.1&options=-c%20role%3Dadmin",
            "'hostaddr', 'options'",
        ),
        ("mssql://u:p@h/d?dsn=other", "'dsn'"),
        ("mssql://u:p@/d?host=other", "'host'"),
        ("mssql://u:p@h?database=other", "'database'"),
        ("mssql://u:p@h/d?user=admin&password=other", "'password', 'user'"),
        (
            "mssql://u:p@h/d?authentication=ActiveDirectoryServicePrincipal",
            "'authentication'",
        ),
        ("mssql://u:p@h/d?Authentication=ActiveDirectoryPassword", "'Authentication'"),
    ],
)
def test_a_query_that_connects_elsewhere_is_refused(uri, keywords):
    """SQLAlchemy would reflect as another user, or on another server or database."""
    with pytest.raises(
        ValidationError, match=f"query sets {keywords},.*--sql-odbc-uri"
    ):
        odbc_uri_from_url(uri)


@pytest.mark.parametrize(
    "uri",
    [
        "postgresql://u:p@h/d?connect_timeout=5&application_name=x",
        "crate://u:p@h/?schema=other&timeout=5",
        "mysql://u:p@h/d?charset=utf8mb4",
        "crate://u:p@h/?ssl=true&ssl_relax_minimum_version=true",
        (
            "mssql://u:p@h/d?Encrypt=strict&TrustServerCertificate=no"
            "&HostNameInCertificate=db.example&ServerCertificate=/c.pem"
        ),
        "mssql://u:p@h/d?TrustServerCertificate=yes&UID=u",
        # pyodbc reads only the lower-case `dsn` and `database` as its own.
        "mssql://u:p@h/d?DSN=x&Database=d",
    ],
)
def test_a_query_that_only_tunes_the_session_is_not_refused(uri):
    """Matched in the dialect's own case: pyodbc reads `odbc_connect` and `dsn` so."""
    assert odbc_uri_from_url(uri).startswith("Driver=")


def test_an_unknown_scheme_asks_for_an_explicit_odbc_uri():
    with pytest.raises(ValidationError, match="--sql-odbc-uri"):
        odbc_uri_from_url("sqlite:///some.db")


def test_register_is_idempotent_and_reaches_dlt():
    register()
    register()
    assert get_table_loader_class(BACKEND_NAME) is AdbcBridgeTableLoader


def test_router_registers_the_backend_and_forwards_the_odbc_uri():
    seen = {}

    def sql_table(**kwargs):
        seen.update(kwargs)

        class _Res:
            max_table_nesting = None

        return _Res()

    router = SqlSourceRouter(table_builder=sql_table)
    router.dlt_source(
        uri="postgresql://u:p@localhost/db",
        table="public.t",
        sql_backend="adbcbridge",
        sql_odbc_uri="Driver={x};Server=h;",
    )
    assert seen["backend"] == "adbcbridge"
    assert seen["backend_kwargs"] == {"odbc_uri": "Driver={x};Server=h;"}
    assert get_table_loader_class(BACKEND_NAME) is AdbcBridgeTableLoader


def test_router_leaves_backend_kwargs_alone_without_an_override():
    seen = {}

    def sql_table(**kwargs):
        seen.update(kwargs)

        class _Res:
            max_table_nesting = None

        return _Res()

    SqlSourceRouter(table_builder=sql_table).dlt_source(
        uri="postgresql://u:p@localhost/db", table="public.t", sql_backend="adbcbridge"
    )
    assert seen["backend_kwargs"] is None


def test_scd2_rejects_the_backend_like_the_other_arrow_backends(tmp_path):
    with pytest.raises(ValidationError, match="adbcbridge"):
        run_ingest(
            source_uri=f"sqlite:///{tmp_path}/src.db",
            dest_uri=f"duckdb:///{tmp_path}/dest.duckdb",
            source_table="main.t",
            dest_table="main.t",
            incremental_strategy="scd2",
            primary_key=["id"],
            sql_backend="adbcbridge",
            pipelines_dir=str(tmp_path / "pipelines"),
        )


# --- the loader itself, with adbcbridge stubbed -----------------------------


class _FakeCursor:
    def __init__(self, batches):
        self._batches = batches

    def execute(self, query):
        self.query = query

    def fetch_record_batch(self):
        yield from self._batches

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class _FakeConnection:
    def __init__(self, batches):
        self.opened = _FakeCursor(batches)

    def cursor(self):
        return self.opened

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def _loader(engine, chunk_size):
    metadata = sqlalchemy.MetaData()
    table = sqlalchemy.Table("t", metadata, sqlalchemy.Column("id", sqlalchemy.Integer))
    columns: dict[str, TColumnSchema] = {"id": {"name": "id", "data_type": "bigint"}}
    return AdbcBridgeTableLoader(
        engine, "sqlalchemy", table, columns, chunk_size=chunk_size
    )


def _stub_adbcbridge(monkeypatch, connect):
    module = types.ModuleType("adbcbridge")
    module.__dict__["connect"] = connect
    monkeypatch.setitem(sys.modules, "adbcbridge", module)


def test_page_size_reaches_the_driver_as_the_batch_size(monkeypatch):
    """`--page-size` is the Arrow batch size adbcBridge is asked for, and the
    loader hands every batch through unchanged."""
    seen = {}

    def connect(**kwargs):
        seen.update(kwargs)
        size = kwargs["batch_size"]
        rows = 1000
        return _FakeConnection(
            [
                pa.record_batch({"id": pa.array(range(start, min(start + size, rows)))})
                for start in range(0, rows, size)
            ]
        )

    _stub_adbcbridge(monkeypatch, connect)
    engine = sqlalchemy.create_engine("sqlite://")
    batches = list(_loader(engine, chunk_size=7).load_rows({"odbc_uri": "Driver={x};"}))

    assert seen["batch_size"] == 7
    assert seen["uri"] == "Driver={x};"
    assert len(batches) == 143  # 1000 rows in batches of 7
    assert {b.num_rows for b in batches[:-1]} == {7}
    assert batches[-1].num_rows == 1000 - 142 * 7
    assert sum(b.num_rows for b in batches) == 1000


def test_a_missing_odbc_driver_names_the_override_knobs(monkeypatch):
    """The most likely first-run failure gets a pointer, not a raw driver error."""

    def connect(**kwargs):
        raise RuntimeError(
            "[unixODBC][Driver Manager]Data source name not found and no default "
            "driver specified (IM002)"
        )

    _stub_adbcbridge(monkeypatch, connect)
    engine = sqlalchemy.create_engine("postgresql://u:p@localhost/db")
    with pytest.raises(
        ValidationError, match="OMNILOAD_ODBC_DRIVER_POSTGRESQL"
    ) as info:
        list(_loader(engine, chunk_size=100).load_rows())
    assert "--sql-odbc-uri" in str(info.value)
    assert "IM002" in str(info.value)


def test_a_missing_driver_for_a_given_string_is_not_told_to_give_one(monkeypatch):
    """A dialect with no derived string still hears about the driver, not the URI."""

    def connect(**kwargs):
        raise RuntimeError(
            "[unixODBC][Driver Manager]Data source name not found and no default "
            "driver specified (IM002)"
        )

    _stub_adbcbridge(monkeypatch, connect)
    engine = sqlalchemy.create_engine("sqlite://")
    with pytest.raises(ValidationError, match="could not load the driver") as info:
        list(_loader(engine, chunk_size=100).load_rows({"odbc_uri": "Driver={x};"}))
    assert "IM002" in str(info.value)
    assert "OMNILOAD_ODBC_DRIVER_" not in str(info.value)
    assert "--sql-odbc-uri" not in str(info.value)


@pytest.mark.parametrize(
    "uri",
    [
        "mssql://u:p@/shop",
        "mssql://u:p@/shop?TrustServerCertificate=yes",
        # One of a database, a login or a query is enough.
        "mssql:///shop",
        "mssql://u:p@",
        "mssql:///?TrustServerCertificate=yes",
    ],
)
def test_a_uri_without_a_host_is_not_taken_for_an_access_token(uri):
    """It reads from the local server, as pyodbc's empty `Server` does."""
    assert ";Server=localhost,1433;" in odbc_uri_from_url(uri)


def test_an_engine_with_an_access_token_is_refused(monkeypatch):
    """The router's engine for `Authentication=ActiveDirectoryAccessToken` has no
    address, so the derived string would name `localhost` and carry no token."""

    def connect(**kwargs):
        raise AssertionError("connected")

    _stub_adbcbridge(monkeypatch, connect)
    # Not `create_engine`, which imports pyodbc, an extra the unit lanes lack.
    engine = types.SimpleNamespace(
        dialect=mssql.dialect(), url=sqlalchemy.make_url("mssql+pyodbc://")
    )
    with pytest.raises(ValidationError, match="Azure access token"):
        list(_loader(engine, chunk_size=100).load_rows())


def test_other_connection_errors_pass_through_unchanged(monkeypatch):
    def connect(**kwargs):
        raise RuntimeError("FATAL: password authentication failed")

    _stub_adbcbridge(monkeypatch, connect)
    engine = sqlalchemy.create_engine("postgresql://u:p@localhost/db")
    with pytest.raises(RuntimeError, match="password authentication"):
        list(_loader(engine, chunk_size=100).load_rows())


def _read_postgresql(monkeypatch, sql_type, array):
    """What the loader asks a PostgreSQL column `v` for, and what it makes of it."""
    connections = []

    def connect(**kwargs):
        connections.append(_FakeConnection([pa.record_batch({"anon_1": array})]))
        return connections[-1]

    _stub_adbcbridge(monkeypatch, connect)
    loader = AdbcBridgeTableLoader(
        sqlalchemy.create_engine("postgresql://u:p@localhost/db"),
        "sqlalchemy",
        sqlalchemy.Table("t", sqlalchemy.MetaData(), sqlalchemy.Column("v", sql_type)),
        {},
        chunk_size=100,
    )
    (batch,) = loader.load_rows()
    assert batch.schema.names == ["v"]
    return " ".join(connections[0].opened.query.split()), batch.column(0)


@pytest.mark.parametrize(
    ("sql_type", "expected"),
    [
        (sqlalchemy.Date(), "CAST(t.v AS VARCHAR(64)) AS anon_1"),
        (sqlalchemy.DateTime(timezone=True), "CAST(t.v AS VARCHAR(64)) AS anon_1"),
        (sqlalchemy.Numeric(), "CAST(t.v AS VARCHAR) AS anon_1"),
        (postgresql.BIT(5), "CAST(t.v AS VARCHAR(5)) AS anon_1"),
        (
            postgresql.ARRAY(sqlalchemy.Integer()),
            "CAST(to_json(t.v) AS VARCHAR) AS anon_1",
        ),
        (sqlalchemy.Numeric(10, 2), "t.v"),
        (postgresql.DOUBLE_PRECISION(), "t.v"),
        (postgresql.MONEY(), "t.v"),
        (postgresql.OID(), "t.v"),
        (sqlalchemy.Text(), "t.v"),
        (sqlalchemy.types.NullType(), "t.v"),
    ],
)
def test_only_what_the_postgresql_driver_changes_is_selected_as_text(
    monkeypatch, sql_type, expected
):
    query, _ = _read_postgresql(monkeypatch, sql_type, pa.array([None], pa.string()))
    assert query == f"SELECT {expected} FROM t"


@pytest.mark.parametrize(
    ("precision", "unit"),
    [(None, "us"), (0, "s"), (1, "ms"), (3, "ms"), (4, "us"), (6, "us")],
)
@pytest.mark.parametrize(("timezone", "suffix"), [(False, ""), (True, "+00")])
def test_a_postgresql_timestamp_keeps_the_unit_of_its_precision(
    monkeypatch, precision, unit, timezone, suffix
):
    sql_type = postgresql.TIMESTAMP(timezone=timezone, precision=precision)
    texts = pa.array([f"2024-02-29 13:45:10{suffix}", "-infinity", "infinity", None])
    _, array = _read_postgresql(monkeypatch, sql_type, texts)
    assert array.type == pa.timestamp(unit, "UTC" if timezone else None)
    values = [v and v.replace(tzinfo=None) for v in array.to_pylist()]
    assert values[:2] == [dt.datetime(2024, 2, 29, 13, 45, 10), dt.datetime.min]
    assert values[2].replace(microsecond=0) == dt.datetime(9999, 12, 31, 23, 59, 59)
    assert values[3] is None


def test_a_postgresql_column_keeps_what_the_driver_says_of_its_field(monkeypatch):
    field = pa.field("anon_1", pa.string(), nullable=False, metadata={"key": "value"})
    batch = pa.record_batch([pa.array(["2024-02-29"])], schema=pa.schema([field]))
    _stub_adbcbridge(monkeypatch, lambda **_: _FakeConnection([batch]))
    engine = sqlalchemy.create_engine("postgresql://u:p@localhost/db")
    column = sqlalchemy.Column("v", sqlalchemy.Date())
    table = sqlalchemy.Table("t", sqlalchemy.MetaData(), column)
    (loaded,) = AdbcBridgeTableLoader(engine, "sqlalchemy", table, {}).load_rows()
    expected = field.with_name("v").with_type(pa.date32())
    assert loaded.schema.field(0).equals(expected, check_metadata=True)


@pytest.mark.parametrize(
    "text",
    [
        "0",
        "-0.000000001",
        "1.123456789",
        "-" + "9" * 29 + "." + "9" * 9,
        "12345678901.5" + "0" * 60,
        "0.000000000000",
    ],
)
def test_a_postgresql_numeric_without_a_precision_is_read_exactly(monkeypatch, text):
    texts = pa.array([None, text])
    _, array = _read_postgresql(monkeypatch, sqlalchemy.Numeric(), texts)
    assert array.type == pa.decimal128(38, 9)
    assert array.to_pylist() == [None, Decimal(text)]


@pytest.mark.parametrize(
    "text",
    [
        "NaN",
        "Infinity",
        "-Infinity",
        "0.0000000001",
        "1.1234567890001",
        "1" + "0" * 29,
        # Arrow wraps these to a number that fits.
        "12345678901234567890123456789012",
        str(2**256 - 1),
        str(2**256),
        "-" + "7" * 5000,
    ],
)
def test_a_postgresql_numeric_with_too_many_digits_is_refused(monkeypatch, text):
    with pytest.raises(ValidationError, match="column 'v': '.*' does not fit"):
        _read_postgresql(monkeypatch, sqlalchemy.Numeric(), pa.array(["1", text]))


def test_a_postgresql_oid_is_not_left_unsigned(monkeypatch):
    oids = pa.array([4_000_000_000, None], pa.uint32())
    _, array = _read_postgresql(monkeypatch, postgresql.OID(), oids)
    assert array.equals(pa.array([4_000_000_000, None], pa.int64()))


@pytest.mark.parametrize(
    ("message", "expected"),
    [
        ("Could not parse time value '24:00:00' for column v", ValidationError),
        ("[08S01] the connection has been lost", OSError),
    ],
)
def test_only_a_value_the_driver_cannot_hand_over_is_explained(
    monkeypatch, message, expected
):
    def batches():
        raise OSError(message)
        yield

    _stub_adbcbridge(monkeypatch, lambda **_: _FakeConnection(batches()))
    engine = sqlalchemy.create_engine("postgresql://u:p@localhost/db")
    with pytest.raises(Exception) as info:
        list(_loader(engine, chunk_size=100).load_rows())
    assert type(info.value) is expected
    assert message in str(info.value)


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("numeric", "NUMERIC"),
        ("numeric(20,12)", "NUMERIC(20, 12)"),
        ("numeric(5,-2)", "NUMERIC(5, -2)"),
        ("timestamp without time zone", "TIMESTAMP WITHOUT TIME ZONE"),
        ("timestamp(0) with time zone", "TIMESTAMP(0) WITH TIME ZONE"),
        ("numeric(20,12)[]", "NUMERIC(20, 12)[]"),
        ("character varying(20)[]", "TEXT[]"),
    ],
)
def test_a_type_is_read_from_the_name_postgresql_gives_it(name, expected):
    assert _type_from_name(name).compile(postgresql.dialect()) == expected


@pytest.mark.parametrize(
    "name", ["", "date", "timestamp_like", "bit(5)", 's."numeric"']
)
def test_another_type_stays_as_reflected(name):
    assert _type_from_name(name) is None
