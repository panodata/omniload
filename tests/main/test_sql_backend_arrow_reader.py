"""The ``arrow_odbc`` SQL backend, with the driver stubbed.

Docker-free, and without an ODBC driver manager. The cross-OS unit jobs deselect
every test with ``odbc`` in its module, name or parameters, since most of those need
one, so the names here spell the backend another way.
"""

import datetime as dt
import importlib
import sys
import types
import uuid
from decimal import Decimal

import dlt
import pendulum
import pyarrow as pa
import pytest
import sqlalchemy as sa
from dlt.sources.sql_database.helpers import (
    TABLE_LOADER_REGISTRY,
    get_table_loader_class,
)
from dlt.sources.sql_database.schema_types import table_to_columns
from sqlalchemy.dialects import mssql, mysql, oracle, postgresql, sqlite
from sqlalchemy.dialects.postgresql import psycopg, psycopg2
from sqlalchemy_cratedb.dialect import CrateDialect
from sqlalchemy_cratedb.type import FloatVector, ObjectArray

from omniload import ValidationError
from omniload.core.router import SqlSourceRouter
from omniload.model import SqlBackend
from omniload.source.sql_database import arrow_odbc as backend
from omniload.source.sql_database.arrow_odbc import (
    BACKEND_NAME,
    ArrowOdbcTableLoader,
    _fit_decimals,
    compile_with_parameters,
    register,
)
from omniload.source.sql_database.callbacks import limit_callback
from omniload.source.sql_database.odbc import family_of_dialect, odbc_uri_from_url

UTC = dt.timezone.utc
PARIS = dt.timezone(dt.timedelta(hours=2))
PLENTY = pa.record_batch({"id": pa.array([1], pa.int32())})


class DriverError(Exception):
    """Stands in for ``arrow_odbc.Error``."""


class FakeReader:
    """Describes the columns before the first batch, as ``arrow_odbc`` does."""

    def __init__(self, batches, schema, error):
        self.batches = batches
        self.schema = schema
        self.error = error

    def __iter__(self):
        yield from self.batches
        if self.error:
            raise self.error


class FakeConnection:
    """Records what reaches the driver, and answers with the given batches."""

    def __init__(self, batches, schema=None, session_error=None, read_error=None):
        self.batches = batches
        self.schema = schema
        self.session_error = session_error
        self.read_error = read_error
        self.uri = None
        self.calls = []
        self.read = {}

    def execute(self, statement):
        self.calls.append(statement)
        if self.session_error:
            raise self.session_error

    def read_arrow_batches(self, query, **options):
        self.calls.append("read")
        self.read = {"query": query, **options}
        schema = self.schema or (self.batches[0] if self.batches else PLENTY).schema
        return FakeReader(self.batches, schema, self.read_error)


@pytest.fixture(autouse=True)
def _no_pgsslmode(monkeypatch):
    """The derived string reads libpq's environment, which the host may set."""
    monkeypatch.delenv("PGSSLMODE", raising=False)
    # The CrateDB client's CAs, and libpq's, which the derivation reads.
    monkeypatch.delenv("REQUESTS_CA_BUNDLE", raising=False)
    monkeypatch.delenv("PGSSLROOTCERT", raising=False)


@pytest.fixture
def driver(monkeypatch):
    """Install a stub ``arrow_odbc`` package; returns a function that arms it."""

    def arm(*batches, schema=None, **errors):
        """Answer with the batches, or with none for a ``schema`` alone."""
        conn = FakeConnection(batches or ([] if schema else [PLENTY]), schema, **errors)
        module = types.ModuleType("arrow_odbc")

        def connect(uri):
            conn.uri = uri
            return conn

        module.__dict__.update(
            connect=connect,
            Error=DriverError,
            TextEncoding=types.SimpleNamespace(UTF16="utf-16"),
        )
        monkeypatch.setitem(sys.modules, "arrow_odbc", module)
        return conn

    return arm


def engine_for(name):
    """An object with the two engine attributes the loader reads, and no DBAPI."""
    dialects = {
        "postgresql": psycopg2.dialect,
        "mssql": mssql.dialect,
        "mysql": mysql.dialect,
        "oracle": oracle.dialect,
        "sqlite": sqlite.dialect,
        "crate": CrateDialect,
    }
    dialect = dialects[name]() if name in dialects else psycopg2.dialect()
    dialect.name = name
    return types.SimpleNamespace(
        dialect=dialect, url=sa.make_url("postgresql://u:p@db/shop")
    )


def loader(columns, name="postgresql", level="full", **options):
    table = sa.Table(
        "t", sa.MetaData(), *(sa.Column(key, kind) for key, kind in columns.items())
    )
    hints = table_to_columns(table, level)
    options.setdefault("chunk_size", 100)
    return ArrowOdbcTableLoader(engine_for(name), "pyarrow", table, hints, **options)


def read(columns, arrays, driver, name="postgresql", level="full"):
    """Run one batch through the loader and return it."""
    driver(pa.record_batch(arrays, names=[f"DRIVER_{i}" for i in range(len(arrays))]))
    (batch,) = loader(columns, name, level).load_rows()
    return batch


# --- registration -----------------------------------------------------------


def test_the_backend_is_a_command_line_choice():
    assert SqlBackend(BACKEND_NAME) is SqlBackend.arrow_odbc


@pytest.mark.parametrize(
    ("options", "expected"),
    [
        ({}, None),
        ({"sql_odbc_uri": "Driver={x};"}, {"odbc_uri": "Driver={x};"}),
    ],
    ids=["derived", "given"],
)
def test_the_router_selects_the_loader(driver, monkeypatch, options, expected):
    """Selecting the backend registers it, and the connection string goes along."""
    driver()
    monkeypatch.setattr(backend, "_registered", False)
    seen = {}

    def sql_table(**kwargs):
        seen.update(kwargs)
        return types.SimpleNamespace()

    SqlSourceRouter(table_builder=sql_table).dlt_source(
        uri="postgresql://u:p@localhost/db",
        table="public.t",
        sql_backend=BACKEND_NAME,
        **options,
    )
    assert backend._registered
    assert seen["backend"] == BACKEND_NAME
    assert seen["backend_kwargs"] == expected


@pytest.mark.parametrize("sslmode", ["verify-full", "disable"])
def test_a_cratedb_sslmode_reaches_the_connection_string(driver, monkeypatch, sslmode):
    """The router leaves the dialect `ssl` alone, and gives the loader the mode."""
    driver()
    seen = {}

    def sql_table(**kwargs):
        seen.update(kwargs)
        return types.SimpleNamespace()

    SqlSourceRouter(table_builder=sql_table).dlt_source(
        uri=f"cratedb://u:p@db/?sslmode={sslmode}",
        table="doc.t",
        sql_backend=BACKEND_NAME,
    )
    assert seen["backend_kwargs"] == {"sslmode": sslmode}
    conn = driver()
    list(loader({"id": sa.Integer}).load_rows(seen["backend_kwargs"]))
    assert f";SSLmode={sslmode};" in conn.uri
    assert "sslmode" not in conn.read


#: Both backends that read through ODBC, under ids the cross-OS jobs do not deselect.
READERS = pytest.mark.parametrize(
    "name", ["adbcbridge", BACKEND_NAME], ids=["bridge", "reader"]
)


@READERS
def test_a_masked_read_registers_the_backend_first(monkeypatch, name):
    """`--mask` wraps the loader dlt has registered for the backend."""
    module = importlib.import_module(f"omniload.source.sql_database.{name}")
    # An earlier test may have registered it in this process.
    monkeypatch.setattr(module, "_registered", False)
    monkeypatch.delitem(TABLE_LOADER_REGISTRY, name, raising=False)
    monkeypatch.setitem(sys.modules, name, types.ModuleType(name))
    seen = {}

    def sql_table(**kwargs):
        seen.update(kwargs)
        return types.SimpleNamespace(columns=None)

    SqlSourceRouter(table_builder=sql_table).dlt_source(
        uri="postgresql://u:p@localhost/db",
        table="public.t",
        sql_backend=name,
        mask=["id:hash"],
    )
    assert issubclass(seen["table_loader_class"], get_table_loader_class(name))


@READERS
def test_a_query_source_does_not_ask_for_the_package(monkeypatch, name):
    """It is read through SQLAlchemy, whatever backend is named."""
    monkeypatch.setitem(sys.modules, name, None)
    seen = {}

    def sql_table(**kwargs):
        seen.update(kwargs)
        return types.SimpleNamespace()

    SqlSourceRouter(table_builder=sql_table).dlt_source(
        uri="postgresql://u:p@localhost/db", table="query:SELECT 1", sql_backend=name
    )
    assert seen["backend"] == "sqlalchemy"


@READERS
def test_exasol_is_refused_before_the_package_is_asked_for(monkeypatch, name):
    monkeypatch.setitem(sys.modules, name, None)
    with pytest.raises(ValidationError, match=f"Exasol.*--sql-backend {name}"):
        SqlSourceRouter().dlt_source(
            uri="exa+websocket://u:p@localhost:8563", table="s.t", sql_backend=name
        )


def test_register_is_idempotent_and_reaches_dlt(driver):
    driver()
    register()
    register()
    assert get_table_loader_class(BACKEND_NAME) is ArrowOdbcTableLoader


def test_a_missing_package_names_the_extra(monkeypatch):
    monkeypatch.setattr(backend, "_registered", False)
    monkeypatch.setitem(sys.modules, "arrow_odbc", None)
    with pytest.raises(ValidationError, match=r"omniload\[arrow-odbc\]"):
        register()


def test_a_missing_driver_manager_is_not_a_raw_loader_error(monkeypatch):
    """The package loads the driver manager's library when it is imported."""

    class Finder:
        def find_spec(self, name, path=None, target=None):
            if name == "arrow_odbc":
                raise OSError("libodbc.so.2: cannot open shared object file")

    monkeypatch.delitem(sys.modules, "arrow_odbc", raising=False)
    monkeypatch.setattr(sys, "meta_path", [Finder(), *sys.meta_path])
    with pytest.raises(ValidationError, match="driver manager.*libodbc.so.2"):
        register()


# --- bound parameters -------------------------------------------------------


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (None, None),
        ("héllo", "héllo"),
        (True, "1"),
        (False, "0"),
        (7, "7"),
        (1.5, "1.5"),
        (Decimal("1E+3"), "1000"),
        (Decimal("0.0000000001"), "0.0000000001"),
        (dt.date(2022, 1, 2), "2022-01-02"),
        # Three digits unless the value needs six: SQL Server's `datetime` takes no more.
        (dt.datetime(2022, 1, 2, 3, 4, 5), "2022-01-02T03:04:05.000"),
        (dt.datetime(2022, 1, 2, 3, 4, 5, 123000), "2022-01-02T03:04:05.123"),
        (dt.datetime(2022, 1, 2, 3, 4, 5, 123456), "2022-01-02T03:04:05.123456"),
        (dt.datetime(1, 1, 1), "0001-01-01T00:00:00.000"),
        (dt.datetime(2022, 1, 2, 1, tzinfo=PARIS), "2022-01-01T23:00:00.000"),
        (pendulum.datetime(2022, 1, 2, 3, tz="UTC"), "2022-01-02T03:00:00.000"),
        (dt.time(3, 4, 5), "03:04:05.000"),
        (dt.time(3, 4, 5, 6), "03:04:05.000006"),
        (dt.time(3, 4, 5, tzinfo=PARIS), "03:04:05.000+02:00"),
    ],
)
def test_a_parameter_is_rendered_as_text(value, expected):
    assert backend._render_parameter(value) == expected


def test_a_parameter_of_an_unknown_type_is_refused():
    with pytest.raises(ValidationError, match="bytes"):
        backend._render_parameter(b"\x00")


ITEMS = sa.Table(
    "t%a",
    sa.MetaData(),
    sa.Column("id", sa.Integer),
    sa.Column("a%b", sa.String),
)


@pytest.mark.parametrize(
    ("dialect", "expected", "limit"),
    [
        (
            psycopg2.dialect(),
            'SELECT "t%a".id, "t%a"."a%b" FROM "t%a" '
            'WHERE "t%a"."a%b" LIKE \'50%\' AND "t%a".id > ? LIMIT ?',
            ["3"],
        ),
        (
            mysql.dialect(),
            "SELECT `t%a`.id, `t%a`.`a%b` FROM `t%a` "
            "WHERE `t%a`.`a%b` LIKE '50%' AND `t%a`.id > ? LIMIT ?",
            ["3"],
        ),
        (
            mssql.dialect(),
            "SELECT TOP 3 [t%a].id, [t%a].[a%b] FROM [t%a] "
            "WHERE [t%a].[a%b] LIKE '50%' AND [t%a].id > ?",
            [],
        ),
        (
            oracle.dialect(),
            'SELECT "t%a".id, "t%a"."a%b" FROM "t%a" '
            'WHERE "t%a"."a%b" LIKE \'50%\' AND "t%a".id > ? '
            "FETCH FIRST 3 ROWS ONLY",
            [],
        ),
        (
            sqlite.dialect(),
            'SELECT "t%a".id, "t%a"."a%b" FROM "t%a" '
            'WHERE "t%a"."a%b" LIKE \'50%\' AND "t%a".id > ? LIMIT ? OFFSET ?',
            ["3", "0"],
        ),
        (
            CrateDialect(),
            'SELECT "t%a".id, "t%a"."a%b" FROM "t%a" '
            'WHERE "t%a"."a%b" LIKE \'50%\' AND "t%a".id > ? LIMIT ?',
            ["3"],
        ),
    ],
    ids=["postgresql", "mysql", "mssql", "oracle", "sqlite", "crate"],
)
def test_a_query_compiles_to_question_marks(dialect, expected, limit):
    style = dialect.paramstyle
    query = (
        ITEMS.select()
        .where(ITEMS.c["a%b"].like(sa.literal_column("'50%'")))
        .where(ITEMS.c.id > 7)
        .limit(3)
    )
    sql, parameters = compile_with_parameters(query, dialect)
    assert " ".join(sql.split()) == expected
    assert parameters == ["7", *limit]
    # The engine goes on using its own dialect.
    assert dialect.paramstyle == style
    assert dialect.identifier_preparer.dialect is dialect


def test_db2_compiles_to_question_marks():
    ibm = pytest.importorskip("ibm_db_sa.ibm_db")
    sql, parameters = compile_with_parameters(
        ITEMS.select().where(ITEMS.c.id > 7), ibm.dialect()
    )
    assert sql.endswith("> ?")
    assert parameters == ["7"]


def test_a_connected_dialect_is_copied_with_what_it_knows():
    engine = sa.create_engine("sqlite://")
    with engine.connect():
        pass
    sql, parameters = compile_with_parameters(
        ITEMS.select().where(ITEMS.c.id > 7), engine.dialect
    )
    assert (sql.count("?"), parameters) == (1, ["7"])


def test_a_dialect_in_use_keeps_its_literals_to_itself():
    """SQLAlchemy caches, per dialect, how a type is rendered and with which escapes."""
    dialect, text = psycopg2.dialect(), sa.String()
    table = sa.Table("t", sa.MetaData(), sa.Column("v", text))
    literal = sa.bindparam("v", "50%", type_=text, literal_execute=True)
    query = table.select().where(table.c.v == literal)

    def for_the_engine():
        options = {"render_postcompile": True}
        return str(query.compile(dialect=dialect, compile_kwargs=options))

    assert for_the_engine().endswith("'50%%'")
    assert compile_with_parameters(query, dialect)[0].endswith("'50%'")
    assert for_the_engine().endswith("'50%%'")

    fresh = psycopg2.dialect()
    assert compile_with_parameters(query, fresh)[0].endswith("'50%'")
    dialect = fresh
    assert for_the_engine().endswith("'50%%'")


@pytest.mark.parametrize("dialect", [psycopg2.dialect(), mssql.dialect()])
def test_parameters_follow_the_placeholders(dialect):
    """A value bound twice, an expanded list, and a limit's neighbours in order."""
    twice = sa.bindparam("twice", "b")
    query = (
        ITEMS.select()
        .where(ITEMS.c.id >= 5)
        .where(sa.or_(ITEMS.c["a%b"] == twice, ITEMS.c["a%b"] > twice))
        .where(ITEMS.c["a%b"].in_(["c", "d"]))
        .where(ITEMS.c.id < 9)
    )
    sql, parameters = compile_with_parameters(query, dialect)
    assert parameters == ["5", "b", "b", "c", "d", "9"]
    assert sql.count("?") == len(parameters)


@pytest.mark.parametrize("expanded", [False, True])
def test_a_column_name_sqlalchemy_escapes_keeps_its_value(expanded):
    """An expanded list in the query changes the names SQLAlchemy files values under."""
    table = sa.Table("t", sa.MetaData(), sa.Column("at (x): y", sa.Integer))
    column = table.c["at (x): y"]
    query = table.select().where(column >= 5).where(column < 9)
    if expanded:
        query = query.where(column.in_([6, 7]))
    _, parameters = compile_with_parameters(query, psycopg2.dialect())
    assert parameters == ["5", "9", "6", "7"][: 4 if expanded else 2]


def test_a_dialect_that_casts_its_parameters_still_does():
    sql, parameters = compile_with_parameters(
        ITEMS.select().where(ITEMS.c.id > 7).limit(3), psycopg.dialect()
    )
    assert "> ?::INTEGER" in sql
    assert parameters == ["7", "3"]


def test_an_incremental_range_reaches_the_driver_in_order(driver):
    conn = driver()
    start, end = dt.datetime(2022, 1, 1), dt.datetime(2023, 1, 1)
    incremental = dlt.sources.incremental(
        "seen", initial_value=start, end_value=end, row_order="asc"
    )
    columns = {"seen": sa.DateTime, "id": sa.Integer}
    driver_batch = pa.record_batch(
        [pa.array([start], pa.timestamp("us")), pa.array([1], pa.int32())],
        names=["seen", "id"],
    )
    conn.batches = [driver_batch]
    (batch,) = loader(
        columns,
        incremental=incremental,
        query_adapter_callback=lambda query, table: query.limit(3),
    ).load_rows()
    assert " ".join(conn.read["query"].split()) == (
        "SELECT CAST(t.seen AS VARCHAR(64)) AS anon_1, t.id FROM t "
        "WHERE t.seen >= ? AND t.seen < ? ORDER BY t.seen ASC LIMIT ?"
    )
    assert conn.read["parameters"] == [
        "2022-01-01T00:00:00.000",
        "2023-01-01T00:00:00.000",
        "3",
    ]
    assert batch.num_rows == 1


@pytest.mark.parametrize(
    ("sql_type", "bound"),
    [
        (sa.DATETIME(), "CAST(? AS DATETIME2)"),
        (mssql.SMALLDATETIME(), "CAST(? AS DATETIME2)"),
        (sa.DateTime(), "CAST(? AS DATETIME2)"),
        (mssql.DATETIME2(), "?"),
        # A start finer than the column takes the type of the start.
        (sa.Date(), "CAST(? AS DATETIME2)"),
    ],
)
def test_a_sql_server_bound_is_compared_in_microseconds(driver, sql_type, bound):
    """`datetime` and `smalldatetime` refuse text finer than they are."""
    conn = driver(schema=pa.schema([("seen", pa.timestamp("us"))]))
    start = dt.datetime(2022, 1, 1, 0, 0, 0, 123456)
    incremental = dlt.sources.incremental("seen", initial_value=start)
    list(loader({"seen": sql_type}, "mssql", incremental=incremental).load_rows())
    assert " ".join(conn.read["query"].split()).endswith(f"WHERE t.seen >= {bound}")
    assert conn.read["parameters"][-1].startswith("2022-01-01")


def test_a_list_of_sql_server_datetimes_is_left_as_it_is(driver):
    """Each value of an expanding `IN` is a parameter of its own, not one to cast."""
    conn = driver(PLENTY.slice(0, 0))
    moments = [dt.datetime(2022, 1, 1), dt.datetime(2022, 1, 2)]
    list(
        loader(
            {"seen": sa.DATETIME()},
            "mssql",
            query_adapter_callback=lambda query, table: query.where(
                table.c.seen.in_(moments)
            ),
        ).load_rows()
    )
    assert " ".join(conn.read["query"].split()).endswith("WHERE t.seen IN (?, ?)")


# --- connection, session and read -------------------------------------------


def test_a_limited_read_is_in_the_order_of_the_column_not_of_its_text(driver):
    """As text, 10 comes before 2, and the cursor would move past 2 for good."""
    conn = driver(PLENTY.slice(0, 0))
    adapter = limit_callback(2, "n")
    list(loader({"n": sa.Numeric(10, 0)}, query_adapter_callback=adapter).load_rows())
    assert " ".join(conn.read["query"].split()) == (
        "SELECT CAST(t.n AS VARCHAR(13)) AS anon_1 FROM t ORDER BY t.n LIMIT ?"
    )


def test_text_sizes_reach_the_postgresql_driver_only_on_request():
    uri = "postgresql://u:p@db/shop"
    plain = odbc_uri_from_url(uri)
    assert odbc_uri_from_url(uri, text_cap=4096) == (
        plain + "MaxLongVarcharSize=4096;MaxVarcharSize=4096;"
    )
    assert odbc_uri_from_url("crate://db/", text_cap=1).endswith("MaxVarcharSize=1;")
    assert "Varchar" not in odbc_uri_from_url("mssql://u:p@db/shop", text_cap=4096)


def test_an_unknown_scheme_names_this_backend():
    with pytest.raises(ValidationError, match=f"'{BACKEND_NAME}'.*--sql-odbc-uri"):
        odbc_uri_from_url("sqlite:///some.db", BACKEND_NAME)


def test_the_loader_names_itself_where_it_cannot_derive_a_string(driver):
    conn = driver()
    unknown = loader({"id": sa.Integer}, "sqlite")
    unknown.engine = types.SimpleNamespace(
        dialect=sqlite.dialect(), url=sa.make_url("sqlite:///some.db")
    )
    with pytest.raises(ValidationError, match=f"'{BACKEND_NAME}'.*--sql-odbc-uri"):
        list(unknown.load_rows())
    assert conn.calls == []


def test_the_family_is_keyed_on_the_dialect_name():
    assert family_of_dialect("crate") == "cratedb"
    assert family_of_dialect("mariadb") == "mysql"
    assert family_of_dialect("oracle") is None


def test_the_connection_string_is_derived_or_taken_as_given(driver):
    conn = driver()
    columns = {"id": sa.Integer}
    list(loader(columns).load_rows())
    assert conn.uri == odbc_uri_from_url("postgresql://u:p@db/shop", text_cap=1 << 20)
    list(loader(columns).load_rows({"odbc_uri": "DSN=mine;"}))
    assert conn.uri == "DSN=mine;"


@pytest.mark.parametrize(
    ("name", "calls"),
    [
        ("postgresql", ["SET TIME ZONE 'UTC'", "read"]),
        ("crate", ["SET TIME ZONE 'UTC'", "read"]),
        ("mssql", ["read"]),
        ("mysql", ["read"]),
        ("oracle", ["read"]),
    ],
)
def test_the_session_is_in_utc_before_the_read(driver, name, calls):
    conn = driver()
    list(loader({"id": sa.Integer}, name).load_rows())
    assert conn.calls == calls


def test_a_failing_session_statement_stops_the_read(driver):
    conn = driver(session_error=DriverError("no such setting"))
    with pytest.raises(ValidationError, match="postgresql: .*TIME ZONE.*no such"):
        list(loader({"id": sa.Integer}).load_rows())
    assert "read" not in conn.calls


def test_page_size_is_the_batch_size_when_there_is_one(driver):
    conn = driver()
    columns = {"id": sa.Integer}
    list(loader(columns, chunk_size=7).load_rows())
    assert conn.read["batch_size"] == 7
    list(loader(columns, chunk_size=None).load_rows())
    assert "batch_size" not in conn.read


def test_value_sizes_have_a_default_and_an_override(driver, monkeypatch):
    conn = driver()
    columns = {"id": sa.Integer}
    list(loader(columns).load_rows())
    assert conn.read["max_text_size"] == conn.read["max_binary_size"] == 1 << 20
    monkeypatch.setenv("OMNILOAD_ARROW_ODBC_MAX_TEXT_SIZE", "4096")
    monkeypatch.setenv("OMNILOAD_ARROW_ODBC_MAX_BINARY_SIZE", "8192")
    list(loader(columns).load_rows())
    assert (conn.read["max_text_size"], conn.read["max_binary_size"]) == (4096, 8192)
    assert "MaxVarcharSize=4096;" in conn.uri


@pytest.mark.parametrize("size", ["0", "-1", "1MB", "²"])
def test_a_value_size_that_is_not_a_size_is_refused(driver, monkeypatch, size):
    driver()
    monkeypatch.setenv("OMNILOAD_ARROW_ODBC_MAX_TEXT_SIZE", size)
    with pytest.raises(ValidationError, match="OMNILOAD_ARROW_ODBC_MAX_TEXT_SIZE"):
        list(loader({"id": sa.Integer}).load_rows())


def test_the_read_buffer_holds_at_least_one_row(driver):
    conn = driver()
    list(loader({"id": sa.Integer}).load_rows())
    assert conn.read["max_bytes_per_batch"] == 128 * 1024 * 1024
    width = 300
    wide = {f"c{i}": sa.Text for i in range(width)}
    conn.batches = [pa.record_batch({f"c{i}": ["x"] for i in range(width)})]
    list(loader(wide).load_rows())
    assert conn.read["max_bytes_per_batch"] > width * 2 * (1 << 20)


NARROW = [sa.Integer, sa.Float, sa.Boolean, sa.Date, sa.DateTime, sa.Time, sa.Uuid]


@pytest.mark.parametrize(
    ("name", "narrow"),
    [
        *((name, kind) for name in ("postgresql", "mssql") for kind in NARROW),
        ("postgresql", sa.String(40)),
        ("mssql", sa.String(40)),
        ("postgresql", postgresql.DOMAIN("amount", sa.Integer)),
    ],
    ids=lambda value: (
        value
        if isinstance(value, str)
        else getattr(value, "__name__", type(value).__name__)
    ),
)
def test_only_text_binary_and_unknown_columns_size_the_read_buffer(
    driver, narrow, name
):
    """Columns of a known width take a fixed one, however large the value limits."""
    width = 300
    conn = driver(PLENTY.slice(0, 0))
    columns = {f"c{i}": narrow for i in range(width)}
    list(loader({**columns, "text": sa.Text}, name).load_rows())
    assert conn.read["max_bytes_per_batch"] == 128 * 1024 * 1024
    for wide in (sa.LargeBinary, sa.types.NullType, sa.String):
        list(loader({**columns, "text": wide}, name).load_rows())
        assert conn.read["max_bytes_per_batch"] == 128 * 1024 * 1024
        list(loader({f"c{i}": wide for i in range(width + 1)}, name).load_rows())
        assert conn.read["max_bytes_per_batch"] > width * 2 * (1 << 20)


@pytest.mark.parametrize("name", ["postgresql", "mssql"])
def test_sized_text_takes_four_bytes_a_character_in_the_read_buffer(driver, name):
    """The most a character takes in UTF-8, past the floor of the buffer."""
    width, length = 300, 200_000
    conn = driver(PLENTY.slice(0, 0))
    list(loader({f"c{i}": sa.String(length) for i in range(width)}, name).load_rows())
    assert conn.read["max_bytes_per_batch"] == width * (4 * (length + 1) + 1024)


@pytest.mark.parametrize(
    "sql_type",
    [sa.String(15), sa.CHAR(5), sa.Numeric(10, 2)],
    ids=["varchar", "char", "numeric"],
)
def test_sized_text_from_cratedb_takes_the_size_limit_in_the_read_buffer(
    driver, sql_type
):
    """CrateDB sends no length, so the driver describes such a column at the limit."""
    width = 300
    conn = driver(PLENTY.slice(0, 0))
    list(loader({f"c{i}": sql_type for i in range(width)}, "crate").load_rows())
    assert conn.read["max_bytes_per_batch"] > width * 2 * (1 << 20)


@pytest.mark.parametrize(
    "dialect, encoding",
    [
        ("postgresql", None),
        ("crate", None),
        ("mssql", "utf-16"),
        ("mysql", "utf-16"),
        ("sqlite", "utf-16"),
    ],
)
def test_the_text_encoding_follows_the_driver_not_the_values(driver, dialect, encoding):
    conn = driver(pa.record_batch({"name": ["x"]}))
    columns = {"name": sa.Text}

    def after(value):
        return loader(
            columns,
            dialect,
            query_adapter_callback=lambda q, t: q.where(t.c.name > value),
        )

    for value in ("plain", "世"):
        list(after(value).load_rows({"odbc_uri": "Driver={X};"}))
        assert conn.read.get("payload_text_encoding") == encoding


def test_a_value_over_the_limit_names_the_settings(driver):
    driver(
        read_error=DriverError(
            "A value (at least one) is too large to be written into the allocated "
            "buffer without truncation."
        )
    )
    with pytest.raises(ValidationError, match="OMNILOAD_ARROW_ODBC_MAX_TEXT_SIZE"):
        list(loader({"id": sa.Integer}).load_rows())


def test_a_read_buffer_that_does_not_fit_in_memory_names_the_settings(driver):
    """arrow-odbc aborts the process unless asked to raise."""
    conn = driver(
        read_error=DriverError(
            "Column buffer is too large to be allocated. Tried to alloacte 1 elements "
            "with 1048577 bytes in size each."
        )
    )
    remedies = "ARROW_ODBC_MAX_TEXT_SIZE.*sql-exclude-columns.*page-size"
    with pytest.raises(ValidationError, match=remedies):
        list(loader({"id": sa.Integer}).load_rows())
    assert conn.read["falliable_allocations"] is True


def test_another_driver_error_passes_through(driver):
    driver(read_error=DriverError("deadlock"))
    with pytest.raises(DriverError, match="deadlock"):
        list(loader({"id": sa.Integer}).load_rows())


def test_another_connect_error_passes_through(driver):
    """A refused login is not a missing driver."""
    driver()

    def connect(uri):
        raise DriverError("FATAL: password authentication failed for user u")

    sys.modules["arrow_odbc"].__dict__["connect"] = connect
    with pytest.raises(DriverError, match="password authentication"):
        list(loader({"id": sa.Integer}).load_rows())


@pytest.mark.parametrize(
    ("name", "options", "named"),
    [
        ("postgresql", {}, True),
        ("postgresql", {"odbc_uri": "Driver={x};"}, False),
        ("db2", {"odbc_uri": "Driver={x};"}, False),
    ],
    ids=["derived", "given", "given-unknown-dialect"],
)
def test_a_missing_driver_names_the_settings(driver, name, options, named):
    """Only a derived string is pointed at the settings that would change it."""
    driver()

    def connect(uri):
        raise DriverError("Data source name not found (IM002)")

    sys.modules["arrow_odbc"].__dict__["connect"] = connect
    with pytest.raises(ValidationError, match="could not load the driver") as info:
        list(loader({"id": sa.Integer}, name).load_rows(options))
    message = str(info.value)
    assert "IM002" in message
    assert ("OMNILOAD_ODBC_DRIVER_POSTGRESQL" in message) == named
    assert ("--sql-odbc-uri" in message) == named


# --- the types dlt reflected ------------------------------------------------


def test_columns_take_the_reflected_names_and_types(driver):
    batch = read(
        {"id": sa.BigInteger, "amount": sa.Numeric(10, 2)},
        [pa.array([1], pa.int32()), pa.array(["12.5"])],
        driver,
    )
    assert batch.schema.names == ["id", "amount"]
    assert batch.schema.types == [pa.int64(), pa.decimal128(10, 2)]
    assert batch.to_pylist() == [{"id": 1, "amount": Decimal("12.50")}]


def test_a_column_count_that_differs_is_refused(driver):
    with pytest.raises(ValidationError, match="returned 2 columns.*selects 1"):
        read({"id": sa.Integer}, [pa.array([1]), pa.array([2])], driver)


@pytest.mark.parametrize("level", ["minimal", "full"])
@pytest.mark.parametrize("zone", [None, UTC], ids=["naive", "aware"])
def test_a_cratedb_timestamp_is_read_from_its_epoch(driver, level, zone):
    batch = read(
        {"at": sa.DateTime(timezone=bool(zone))},
        [pa.array([1640995200123, -62135596800000, 253402300799999, None])],
        driver,
        "crate",
        level,
    )
    assert batch.schema.types == [pa.timestamp("us", zone and "UTC")]
    assert batch.column(0).to_pylist() == [
        dt.datetime(2022, 1, 1, 0, 0, 0, 123000, zone),
        dt.datetime(1, 1, 1, tzinfo=zone),
        dt.datetime(9999, 12, 31, 23, 59, 59, 999000, zone),
        None,
    ]


@pytest.mark.parametrize("value", [253402300800000, -62135596800001])
def test_a_cratedb_timestamp_out_of_range_is_refused(driver, value):
    with pytest.raises(ValidationError, match="Column 'at' arrived.*years 1 to 9999"):
        read({"at": sa.DateTime()}, [pa.array([0, value])], driver, "crate")


@pytest.mark.parametrize(
    "sql_type", [sa.ARRAY(sa.Integer), ObjectArray, FloatVector(2)]
)
def test_a_cratedb_array_is_refused(driver, sql_type):
    conn = driver()
    with pytest.raises(ValidationError, match="'list' is an array.*exclude-columns"):
        list(loader({"list": sql_type}, "crate").load_rows())
    assert conn.calls == []


def test_a_json_null_is_no_value_as_from_the_other_backends(driver):
    texts = ['{"a": null}', "null", " null ", '"null"', None]
    batch = read({"doc": postgresql.JSONB()}, [pa.array(texts)], driver)
    assert batch.column(0).to_pylist() == ['{"a": null}', None, None, '"null"', None]


def test_an_engine_without_an_address_is_refused(driver):
    """As with an Azure access token, where `localhost` would be the wrong server."""
    conn = driver()
    reader = loader({"id": sa.Integer}, "mssql")
    reader.engine.url = sa.make_url("mssql+pyodbc://")
    with pytest.raises(ValidationError, match="Azure access token"):
        list(reader.load_rows())
    assert conn.uri is None


@pytest.mark.parametrize(
    ("uri", "keyword"),
    [
        ("mssql+pyodbc:///?odbc_connect=DSN%3Dshop", "odbc_connect"),
        ("mssql+pyodbc://u:p@/shop?host=remote", "host"),
    ],
    # `odbc` in a test id deselects it in the cross-OS lanes.
    ids=["connect-string", "host-in-query"],
)
def test_an_mssql_uri_whose_query_names_the_connection_is_refused_for_it(
    driver, uri, keyword
):
    """The keyword is refused before the check for an access token, so a URI without a
    host is not read from localhost."""
    conn = driver()
    reader = loader({"id": sa.Integer}, "mssql")
    reader.engine.url = sa.make_url(uri)
    with pytest.raises(ValidationError, match=f"query sets '{keyword}'"):
        list(reader.load_rows())
    assert conn.uri is None


@pytest.mark.parametrize(
    ("name", "sql_type"),
    [
        ("mssql", mssql.DATETIMEOFFSET()),
        ("postgresql", sa.DateTime(timezone=True)),
        ("oracle", sa.DateTime(timezone=True)),
        ("oracle", oracle.TIMESTAMP(local_timezone=True)),
    ],
    ids=["mssql", "postgresql", "oracle", "oracle-local"],
)
def test_an_instant_without_its_zone_is_refused(driver, name, sql_type):
    with pytest.raises(
        ValidationError, match=r"^Column 'at' is time-zone-aware.*pyarrow"
    ):
        read(
            {"at": sql_type},
            [pa.array([dt.datetime(2022, 1, 1)], pa.timestamp("us"))],
            driver,
            name,
        )


@pytest.mark.parametrize("level", ["minimal", "full"])
def test_an_instant_with_its_offset_as_text_becomes_utc(driver, level):
    batch = read(
        {"at": mssql.DATETIMEOFFSET()},
        [
            pa.array(
                [
                    "2022-01-01 12:00:00.1234567 +02:00",
                    "2022-01-01 12:00:00 -05:30",
                    "9999-12-31 23:59:59.9999999 +00:00",
                    None,
                ]
            )
        ],
        driver,
        "mssql",
        level,
    )
    assert batch.schema.types == [pa.timestamp("us", "UTC")]
    assert batch.column(0).to_pylist() == [
        dt.datetime(2022, 1, 1, 10, 0, 0, 123456, UTC),
        dt.datetime(2022, 1, 1, 17, 30, tzinfo=UTC),
        dt.datetime(9999, 12, 31, 23, 59, 59, 999999, UTC),
        None,
    ]


@pytest.mark.parametrize("sql_type", [postgresql.TIME(timezone=True), sa.Time()])
def test_a_time_of_day_with_an_offset_is_not_an_instant(sql_type):
    """A `timetz` has no date, so it stays the text the driver returns."""
    texts = pa.array(["13:45:10+02", None])
    column = sa.Column("at", sql_type)
    assert backend._normalize(texts, column, "postgresql").equals(texts)


TIMETZ = postgresql.TIME(timezone=True)
STATUS = postgresql.ENUM("pending", "active", "done", name="status")


def test_a_time_with_an_offset_loads_alike_on_every_python(driver):
    """`time.fromisoformat`, which dlt parses it with, differs between versions."""
    texts = ["13:45:10+02", "13:45:10.5-05:30", "23:59:59.999999+13:00:15", None]
    batch = read({"at": TIMETZ}, [pa.array(texts)], driver)
    assert batch.schema.types == [pa.time64("us")]
    assert batch.column(0).to_pylist() == [
        dt.time(13, 45, 10),
        dt.time(13, 45, 10, 500000),
        dt.time(23, 59, 59, 999999),
        None,
    ]
    batch = read({"at": TIMETZ}, [pa.array(texts)], driver, level="minimal")
    assert batch.column(0).to_pylist() == texts
    with pytest.raises(ValidationError, match="Column 'at' arrived.*24:00:00"):
        read({"at": TIMETZ}, [pa.array(["24:00:00+00"])], driver)


def test_an_instant_as_text_without_an_offset_is_refused(driver):
    with pytest.raises(ValidationError, match="Column 'at' arrived.*pyarrow"):
        read(
            {"at": mssql.DATETIMEOFFSET()},
            [pa.array(["2022-01-01 12:00:00"])],
            driver,
            "mssql",
        )


def test_types_that_lose_a_value_are_corrected_before_the_read(driver):
    """In nanoseconds the driver fails on the year 9999, in 32 bits 0.1 changes.

    An unsigned number fails to load where a destination reads it as signed.
    """
    conn = driver()
    list(loader({"id": sa.Integer}).load_rows())
    derived = {
        "a": pa.timestamp("ns"),
        "b": pa.timestamp("ms"),
        "c": pa.time64("ns"),
        "d": pa.timestamp("ns", "UTC"),
        "e": pa.float32(),
        "f": pa.int32(),
        "g": pa.uint8(),
        "h": pa.uint16(),
        "i": pa.uint32(),
        "j": pa.uint64(),
    }
    asked = conn.read["map_schema"](pa.schema(derived))
    assert dict(zip(asked.names, asked.types)) == {
        **derived,
        "a": pa.timestamp("us"),
        "d": pa.timestamp("us", "UTC"),
        "e": pa.float64(),
        "g": pa.int16(),
        "h": pa.int32(),
        "i": pa.int64(),
    }


@pytest.mark.parametrize("level", ["minimal", "full"])
def test_a_time_is_cut_to_microseconds(driver, level):
    nanoseconds = 3_723_123_456_700
    batch = read(
        {"at": sa.Time},
        [pa.array([nanoseconds], pa.time64("ns"))],
        driver,
        "mssql",
        level,
    )
    assert batch.column(0).to_pylist() == [dt.time(1, 2, 3, 123456)]


@pytest.mark.parametrize("level", ["minimal", "full"])
@pytest.mark.parametrize("unit", [pa.time32("s"), pa.time64("us")], ids=str)
def test_the_end_of_a_day_is_no_position_for_a_cursor(driver, level, unit):
    """dlt would store midnight, and the next run load every row again."""
    noon, end = 43_200, 86_400
    number, scale = (pa.int64(), 1_000_000)
    if unit == pa.time32("s"):
        number, scale = (pa.int32(), 1)

    def load(cursor, *seconds):
        clock = pa.array([None, *(s * scale for s in seconds)], number).cast(unit)
        driver(pa.record_batch({"clock": clock, "other": clock}))
        columns = {"clock": sa.Time, "other": sa.Time}
        incremental = dlt.sources.incremental(cursor) if cursor else None
        return list(loader(columns, level=level, incremental=incremental).load_rows())

    with pytest.raises(ValidationError, match="'other' holds a time of 24:00:00"):
        load("other", noon, end)
    assert len(load("other", noon)) == len(load("other")) == 1
    assert len(load(None, noon, end)) == 1


@pytest.mark.parametrize("level", ["minimal", "full"])
@pytest.mark.parametrize(
    "sql_type", [TIMETZ, postgresql.DOMAIN("closing", TIMETZ)], ids=["type", "domain"]
)
def test_a_time_with_an_offset_is_no_cursor(driver, level, sql_type):
    """dlt would store it without the offset, and the next run skip rows."""
    conn = driver(pa.record_batch({"at": ["13:45:10+02"], "id": [1]}))
    columns = {"at": sql_type, "id": sa.Integer}
    with pytest.raises(ValidationError, match="'at' is a time with an offset"):
        cursor = dlt.sources.incremental("at")
        list(loader(columns, level=level, incremental=cursor).load_rows())
    assert conn.calls == []
    cursor = dlt.sources.incremental("id")
    assert len(list(loader(columns, level=level, incremental=cursor).load_rows())) == 1


def arm(driver, batch, rows):
    """Arm the driver with the batch, or, for an empty table, with its columns."""
    return driver(batch) if rows else driver(schema=batch.schema)


@pytest.mark.parametrize("rows", [1, 0], ids=["rows", "empty"])
@pytest.mark.parametrize(
    ("sql_type", "text", "level", "refused"),
    [
        (sa.Numeric(), "9", "minimal", True),
        (postgresql.DOMAIN("price", sa.Numeric(10, 2)), "9", "full", False),
        (postgresql.DOMAIN("price", sa.Numeric()), "9", "full", True),
        (postgresql.MONEY(), "$9.00", "full", True),
        (postgresql.INTERVAL(), "9 days", "full", True),
        (sa.Numeric(), "9", "full", False),
        (sa.Text(), "9", "minimal", False),
        (postgresql.DOMAIN("name", sa.Text()), "9", "full", False),
        (postgresql.UUID(), "6f1f1a5e-0000-4000-8000-00000000000a", "minimal", False),
        (sa.Boolean(), "1", "minimal", False),
        (postgresql.BIT(3), "010", "full", False),
        (postgresql.DOMAIN("code", postgresql.BIT(3)), "010", "full", False),
        (STATUS, "done", "minimal", True),
        (STATUS, "done", "full", True),
        (postgresql.DOMAIN("state", STATUS), "done", "full", True),
        (postgresql.CITEXT(), "a", "full", True),
    ],
)
def test_text_is_a_cursor_only_where_it_sorts_alike(
    driver, sql_type, text, level, refused, rows
):
    """Among texts `9` is later than `100`, which the next run would drop."""
    arm(driver, pa.record_batch({"val": [text], "id": [1]}), rows)
    columns = {"val": sql_type, "id": sa.Integer}

    def load(cursor):
        incremental = dlt.sources.incremental(cursor)
        return len(
            list(loader(columns, level=level, incremental=incremental).load_rows())
        )

    if refused:
        with pytest.raises(ValidationError, match="'val' loads as text"):
            load("val")
    else:
        assert load("val") == rows
    assert load("id") == rows


@pytest.mark.parametrize("rows", [1, 0], ids=["rows", "empty"])
@pytest.mark.parametrize("level", ["minimal", "full"])
@pytest.mark.parametrize(
    ("family", "sql_type"),
    [
        ("mssql", mssql.UNIQUEIDENTIFIER()),
        ("mysql", sa.UUID()),
        ("crate", sa.UUID()),
        ("sqlite", sa.UUID()),
        ("mysql", mysql.ENUM("pending", "active", "done")),
        ("mysql", mysql.SET("pending", "active")),
    ],
)
def test_a_type_with_an_order_of_its_own_is_no_cursor(
    driver, family, sql_type, level, rows
):
    """Only PostgreSQL is known to sort a UUID as its text."""
    arm(driver, pa.record_batch({"val": ["active"], "id": [1]}), rows)
    columns = {"val": sql_type, "id": sa.Integer}

    def load(cursor):
        incremental = dlt.sources.incremental(cursor)
        return list(
            loader(columns, family, level=level, incremental=incremental).load_rows()
        )

    with pytest.raises(ValidationError, match="'val' loads as text"):
        load("val")
    assert len(load("id")) == rows


@pytest.mark.parametrize("rows", [1, 0], ids=["rows", "empty"])
@pytest.mark.parametrize("level", ["minimal", "full"])
@pytest.mark.parametrize(
    ("family", "sql_type", "arrow_type"),
    [
        ("mssql", mssql.ROWVERSION(), pa.binary(8)),
        ("mssql", mssql.VARBINARY(8), pa.binary()),
        ("postgresql", postgresql.BYTEA(), pa.large_binary()),
    ],
)
def test_binary_is_no_cursor(driver, family, sql_type, arrow_type, level, rows):
    """The next run could not pass the stored bytes to the database."""
    batch = pa.record_batch({"val": pa.array([b"12345678"], arrow_type), "id": [1]})
    arm(driver, batch, rows)
    columns = {"val": sql_type, "id": sa.Integer}

    def load(cursor):
        incremental = dlt.sources.incremental(cursor)
        return list(
            loader(columns, family, level=level, incremental=incremental).load_rows()
        )

    with pytest.raises(ValidationError, match="'val' is binary"):
        load("val")
    assert len(load("id")) == rows


def test_a_cursor_that_is_no_time_may_have_any_value(driver):
    values = {"number": [200_000_000_000], "name": ["24:00:00"]}
    driver(pa.record_batch(values))
    columns = {"number": sa.BigInteger, "name": sa.String}
    for cursor in columns:
        incremental = dlt.sources.incremental(cursor)
        assert len(list(loader(columns, incremental=incremental).load_rows())) == 1


@pytest.mark.parametrize("sql_type", [mssql.UNIQUEIDENTIFIER(), postgresql.UUID()])
def test_a_uuid_is_in_lower_case_as_from_the_other_backends(driver, sql_type):
    value = uuid.UUID("6f1f1a5e-0000-4000-8000-00000000000a")
    batch = read(
        {"key": sql_type, "name": sa.Text},
        [pa.array([str(value).upper()]), pa.array(["UPPER"])],
        driver,
    )
    assert batch.to_pylist() == [{"key": str(value), "name": "UPPER"}]


@pytest.mark.parametrize(
    ("name", "sql_type", "expected"),
    [
        ("postgresql", sa.Date(), "CAST(t.v AS VARCHAR(64)) AS anon_1"),
        (
            "postgresql",
            sa.DateTime(timezone=True),
            "CAST(t.v AS VARCHAR(64)) AS anon_1",
        ),
        ("postgresql", postgresql.MONEY(), "CAST(t.v AS VARCHAR(64)) AS anon_1"),
        ("postgresql", postgresql.BIT(5), "CAST(t.v AS VARCHAR(5)) AS anon_1"),
        ("postgresql", postgresql.OID(), "CAST(t.v AS BIGINT) AS anon_1"),
        (
            "postgresql",
            postgresql.ARRAY(sa.Integer),
            "CAST(to_json(t.v) AS VARCHAR) AS anon_1",
        ),
        (
            "postgresql",
            postgresql.ARRAY(sa.Numeric),
            "CAST(to_json(CAST(t.v AS TEXT[])) AS VARCHAR) AS anon_1",
        ),
        ("postgresql", sa.Numeric(10, 2), "CAST(t.v AS VARCHAR(15)) AS anon_1"),
        ("postgresql", sa.Numeric(), "CAST(t.v AS VARCHAR) AS anon_1"),
        (
            "postgresql",
            postgresql.DOMAIN("d", postgresql.DOMAIN("e", sa.Date())),
            "CAST(t.v AS VARCHAR(64)) AS anon_1",
        ),
        # SQLAlchemy reflects a domain without the length of its type, `BIT(1)` here.
        (
            "postgresql",
            postgresql.DOMAIN("d", postgresql.BIT(1)),
            "CAST(t.v AS VARCHAR) AS anon_1",
        ),
        (
            "postgresql",
            postgresql.DOMAIN("d", sa.Numeric(1, 0)),
            "CAST(t.v AS VARCHAR) AS anon_1",
        ),
        # A type SQLAlchemy does not know, such as `xid`, as the other backends read it.
        ("postgresql", sa.types.NullType(), "CAST(t.v AS VARCHAR) AS anon_1"),
        ("postgresql", postgresql.DOUBLE_PRECISION(), "t.v"),
        ("postgresql", sa.Text(), "t.v"),
        ("crate", sa.Numeric(10, 2), "CAST(t.v AS STRING) AS anon_1"),
        ("crate", sa.DateTime(timezone=True), "CAST(t.v AS LONG) AS anon_1"),
        ("crate", sa.Text(), "t.v"),
        ("mssql", sa.Numeric(10, 2), "t.v"),
        ("mssql", sa.Date(), "t.v"),
    ],
)
def test_a_type_the_postgresql_driver_changes_is_selected_in_another_form(
    driver, name, sql_type, expected
):
    conn = driver(PLENTY.slice(0, 0))
    list(loader({"v": sql_type}, name).load_rows())
    assert " ".join(conn.read["query"].split()) == f"SELECT {expected} FROM t"


def test_a_number_as_wide_as_it_can_be_fits_its_text():
    """The length is a cast in the database, which cuts what is longer."""
    for precision, scale in ((1, 0), (1, 1), (10, 2), (3, 3), (2, 5), (3, -2)):
        column = sa.Column("v", sa.Numeric(precision, scale))
        widest = Decimal((1, (9,) * precision, -scale))
        selected = backend._selected(column, "postgresql")
        length = selected.element.type.length
        assert len(format(widest, "f")) <= length
        assert len("NaN") <= length


@pytest.mark.parametrize("level", ["minimal", "full"])
@pytest.mark.parametrize(
    ("sql_type", "texts", "arrow_type", "expected"),
    [
        (
            sa.Date(),
            ["2024-02-29", "infinity", "-infinity", None],
            pa.date32(),
            [dt.date(2024, 2, 29), dt.date.max, dt.date.min, None],
        ),
        (
            sa.DateTime(),
            ["2024-02-29 13:45:10.123456", "infinity", "-infinity", None],
            pa.timestamp("us"),
            [
                dt.datetime(2024, 2, 29, 13, 45, 10, 123456),
                dt.datetime.max,
                dt.datetime.min,
                None,
            ],
        ),
        (
            sa.DateTime(timezone=True),
            ["2024-02-29 13:45:10+00", "infinity", "-infinity", None],
            pa.timestamp("us", "UTC"),
            [
                dt.datetime(2024, 2, 29, 13, 45, 10, tzinfo=UTC),
                dt.datetime.max.replace(tzinfo=UTC),
                dt.datetime.min.replace(tzinfo=UTC),
                None,
            ],
        ),
    ],
    ids=["date", "timestamp", "timestamptz"],
)
def test_a_postgresql_date_is_parsed_from_its_text(
    driver, level, sql_type, texts, arrow_type, expected
):
    batch = read({"at": sql_type}, [pa.array(texts)], driver, level=level)
    assert batch.schema.types == [arrow_type]
    assert batch.column(0).to_pylist() == expected


@pytest.mark.parametrize(
    ("sql_type", "text"),
    [
        (sa.Date(), "0044-03-15 BC"),
        (sa.Date(), "10000-01-01"),
        (sa.DateTime(), "0044-03-15 01:02:03 BC"),
        (sa.DateTime(), "10000-01-01 00:00:00"),
        (sa.DateTime(timezone=True), "0044-03-15 01:02:03+00 BC"),
        (sa.DateTime(timezone=True), "10000-01-01 00:00:00+00"),
        (sa.Numeric(10, 2), "NaN"),
        (sa.Numeric(), "NaN"),
    ],
)
def test_a_value_without_a_counterpart_names_the_column(driver, sql_type, text):
    with pytest.raises(ValidationError, match="Column 'v' arrived"):
        read({"v": sql_type}, [pa.array([text])], driver)


@pytest.mark.parametrize("level", ["minimal", "full"])
def test_a_numeric_takes_its_declared_type(driver, level):
    batch = read({"n": sa.Numeric(10, 2)}, [pa.array(["12.5"])], driver, level=level)
    assert batch.schema.types == [pa.decimal128(10, 2)]
    assert batch.column(0).to_pylist() == [Decimal("12.50")]


def test_a_numeric_too_wide_for_decimal128_takes_decimal256(driver):
    batch = read({"n": sa.Numeric(50, 2)}, [pa.array(["12.5"])], driver)
    assert batch.schema.types == [pa.decimal256(50, 2)]
    assert batch.column(0).to_pylist() == [Decimal("12.50")]


@pytest.mark.parametrize(
    ("precision", "scale", "text"), [(3, -2, "12300"), (2, 5, "0.00012")]
)
def test_a_numeric_may_have_a_scale_outside_its_precision(
    driver, precision, scale, text
):
    batch = read({"n": sa.Numeric(precision, scale)}, [pa.array([text])], driver)
    assert batch.schema.types == [pa.decimal128(precision, scale)]
    assert batch.column(0).to_pylist() == [Decimal(text)]


def read_as(data_type, sql_type, array, driver, name="postgresql", level="full"):
    """Read a column that the user gives a type, as `--columns` does."""
    driver(pa.record_batch([array], names=["DRIVER_0"]))
    source = loader({"n": sql_type}, name, level)
    source.columns = {"n": {"name": "n", "data_type": data_type}}
    (batch,) = source.load_rows()
    return batch.column(0)


# As `decimal(38, 9)`, Arrow turns each of these into another number.
WRAPPED = {
    "6722340452780759740568693517716367": (34, 0),
    str(2**256 - 1): (78, 0),
    "55309848196823748152541994920.7209673502": (29, 10),
    "9.825905988946105594442533227903845117104764108718": (1, 48),
    f"0.{'0' * 47}5": (0, 48),
}


@pytest.mark.parametrize("sign", ["", "-"])
@pytest.mark.parametrize(
    ("text", "digits"),
    [*WRAPPED.items(), (f"1{'0' * 29}", (30, 0)), ("1.1234567891", (1, 10))],
)
def test_a_numeric_without_precision_is_refused_if_it_does_not_fit(
    driver, sign, text, digits
):
    with pytest.raises(ValidationError) as error:
        read({"n": sa.Numeric}, [pa.array(["1.5", None, sign + text])], driver)
    message = str(error.value)
    assert (
        "Column 'n' holds a number with {} digits before the decimal point and {} "
        "after it".format(*digits)
    ) in message
    assert "room for 29 and 9" in message
    assert "'--sql-backend arrow_odbc --columns n:text'" in message


@pytest.mark.parametrize(
    "text",
    [
        "0",
        "0.000000000000",
        "-0.000000001",
        "1.123456789",
        f"{'9' * 29}.{'9' * 9}",
        f"-{'9' * 29}.{'9' * 9}",
        f"1.5{'0' * 60}",
    ],
)
def test_a_numeric_without_precision_is_exact_if_it_fits(driver, text):
    batch = read({"n": sa.Numeric}, [pa.array([None, text, "7"])], driver)
    assert batch.schema.types == [pa.decimal128(38, 9)]
    assert batch.column(0).to_pylist() == [None, Decimal(text), 7]


@pytest.mark.parametrize("text", [*WRAPPED, "NaN"])
def test_a_numeric_loaded_as_text_is_not_checked(driver, text):
    array = read_as("text", sa.Numeric(), pa.array([text]), driver)
    assert array.to_pylist() == [text]


@pytest.mark.parametrize("name", ["postgresql", "mssql"])
@pytest.mark.parametrize("text", [*WRAPPED, "1e33", "1E+33", "5e-48"])
def test_a_text_loaded_as_decimal_is_checked(driver, name, text):
    with pytest.raises(ValidationError, match="Column 'n' holds a number"):
        read_as("decimal", sa.Text(), pa.array(["1.5", text]), driver, name)


def test_a_text_loaded_as_wei_is_checked(driver):
    texts = ["9" * 76, "5.00", f"5.{'0' * 80}"]
    for text in texts:
        array = read_as("wei", sa.Text(), pa.array([text]), driver)
        assert array.to_pylist() == [Decimal(text)]
    for text in (str(2**256 + 7), "1.5"):
        with pytest.raises(ValidationError, match="Column 'n' holds a number"):
            read_as("wei", sa.Text(), pa.array([text]), driver)


def test_a_large_string_is_checked_as_well(driver):
    texts = pa.array(["1.5", *WRAPPED], pa.large_string())
    array = read_as("decimal", sa.Text(), texts[:1], driver)
    assert array.to_pylist() == [Decimal("1.5")]
    with pytest.raises(ValidationError, match="Column 'n' holds a number"):
        read_as("decimal", sa.Text(), texts, driver)


def test_a_text_loaded_as_decimal_may_be_written_in_any_form(driver):
    texts = [None, "+5", "1e5", "1.5E-3", ".5", "5.", "007", f"{'0' * 40}8"]
    texts += [f".{'0' * 60}", f"1{'0' * 40}e-40"]
    array = read_as("decimal", sa.Text(), pa.array(texts), driver, "mssql")
    assert array.to_pylist() == [text and Decimal(text) for text in texts]


@pytest.mark.parametrize("exponent", ["e", "E"])
def test_an_exponent_is_seen_among_short_numbers(driver, exponent):
    """A batch of short numbers skips the check, unless one has an exponent."""
    texts = pa.array([None, "1.5", "2", f"5{exponent}-48", None])
    assert read_as("decimal", sa.Text(), texts[:3], driver).to_pylist() == [
        None,
        Decimal("1.5"),
        2,
    ]
    with pytest.raises(ValidationError, match="Column 'n' holds a number"):
        read_as("decimal", sa.Text(), texts[1:], driver)


@pytest.mark.parametrize("text", ["", ".", "1_000", "NaN", "Infinity", "-Infinity"])
def test_a_text_that_is_no_number_is_refused_by_arrow(driver, text):
    with pytest.raises(ValidationError, match="Column 'n' arrived from the ODBC"):
        read_as("decimal", sa.Text(), pa.array(["1", text]), driver)


def test_a_declared_decimal_loaded_as_another_is_checked(driver):
    """Arrow's cast between two decimals wraps as well, here without a type from dlt."""
    numbers = [Decimal(text) for text in ("5", *WRAPPED)][:2]
    options = {"name": "mssql", "level": "minimal"}
    fits, wraps = (pa.array([number], pa.decimal128(38, 0)) for number in numbers)
    column = sa.Numeric(38, 0)
    assert read_as("decimal", column, fits, driver, **options).to_pylist() == [5]
    with pytest.raises(ValidationError, match="Column 'n' holds a number with 34"):
        read_as("decimal", column, wraps, driver, **options)


@pytest.mark.parametrize("level", ["full", "minimal"])
def test_a_numeric_of_more_than_38_decimals_loads_as_another_type(driver, level):
    """Arrow has no text for a `decimal128` with such a scale."""
    column, texts = sa.Numeric(38, 40), ["0.001", None, "0"]
    array = read_as("text", column, pa.array(texts), driver, level=level)
    assert array.to_pylist() == texts
    array = read_as("double", column, pa.array(texts), driver, level=level)
    assert array.to_pylist() == [0.001, None, 0]
    # With `full`, dlt keeps the declared scale, which Parquet cannot hold.
    if level == "minimal":
        batch = read({"n": column}, [pa.array(texts)], driver, level=level)
        assert batch.column(0).to_pylist() == texts
        array = read_as("decimal", column, pa.array(texts), driver, level=level)
        assert array.to_pylist() == [Decimal("0.001"), None, 0]
        long = pa.array([f"0.00{'1' * 38}"])
        with pytest.raises(ValidationError, match="holds a number with 0 digits"):
            read_as("decimal", column, long, driver, level=level)


@pytest.mark.parametrize(
    ("number", "arrow_type"),
    [
        # The digits of the type start after two zeros.
        ("0.0340282366920938463463374607431768211457", pa.decimal128(38, 40)),
        ("0.1", pa.decimal256(40, 50)),
        ("1", pa.decimal256(50, 50)),
    ],
)
def test_a_scale_above_the_precision_leaves_less_room(number, arrow_type):
    array = pa.array([Decimal(number)], pa.decimal256(76, 40))
    for numbers in (array, array.cast(pa.string())):
        with pytest.raises(ValidationError, match="Column 'n' holds a number"):
            _fit_decimals(numbers, "n", arrow_type)


def test_a_type_with_a_negative_scale_is_left_alone():
    """Written in full, such a number may have more digits than Arrow reads."""
    array = pa.array(["5.31691198313966349161522824112137930E+42"])
    array = array.cast(pa.decimal128(38, -5))
    assert _fit_decimals(array, "n", pa.decimal128(38, -6)) is array


@pytest.mark.parametrize(
    ("precision", "scale", "text"),
    [
        (60, 0, "9" * 60),
        (60, 12, f"-{'9' * 48}.{'9' * 12}"),
        (50, 50, f"0.{'9' * 50}"),
        (40, 50, f"0.{'0' * 10}{'9' * 40}"),
        (50, -2, f"{'9' * 50}00"),
    ],
)
def test_a_numeric_too_wide_for_decimal128_is_exact(driver, precision, scale, text):
    batch = read({"n": sa.Numeric(precision, scale)}, [pa.array([text])], driver)
    assert batch.schema.types == [pa.decimal256(precision, scale)]
    assert batch.column(0).to_pylist() == [Decimal(text)]


@pytest.mark.parametrize(
    ("level", "expected"),
    [("minimal", [pa.int32(), pa.string()]), ("full", [pa.int64(), pa.string()])],
)
def test_a_column_without_a_hint_keeps_the_type_of_the_driver(driver, level, expected):
    """dlt has no type for an interval at any level, and for nothing at `minimal`."""
    batch = read(
        {"id": sa.BigInteger, "span": postgresql.INTERVAL()},
        [pa.array([1], pa.int32()), pa.array(["1 day 02:00:00"])],
        driver,
        level=level,
    )
    assert batch.schema.types == expected
    assert batch.to_pylist() == [{"id": 1, "span": "1 day 02:00:00"}]


def test_an_arrow_type_dlt_cannot_cast_names_the_column(driver):
    with pytest.raises(ValidationError, match="Column 'id' arrived.*pyarrow"):
        read(
            {"id": sa.Integer},
            [pa.array([pa.MonthDayNano([1, 2, 3])])],
            driver,
        )


def test_an_empty_source_yields_nothing(driver):
    """dlt takes an empty Arrow item for a loaded table, and `replace` clears it."""
    conn = driver()
    for batches in ([], [PLENTY.slice(0, 0)]):
        conn.batches = batches
        assert list(loader({"id": sa.Integer}).load_rows()) == []


def test_closing_the_reader_releases_the_connection(driver):
    import gc
    import weakref

    conn = weakref.ref(driver(PLENTY, PLENTY))
    rows = loader({"id": sa.Integer}).load_rows()
    next(rows)
    rows.close()
    del sys.modules["arrow_odbc"]
    gc.collect()
    assert conn() is None


def test_a_failed_read_releases_the_connection(driver):
    """dlt keeps the exception, and its traceback the loader's frame."""
    import gc
    import weakref

    holder = [driver(pa.record_batch({"a": [1], "b": [2]}))]
    conn = weakref.ref(holder[0])
    sys.modules["arrow_odbc"].__dict__["connect"] = lambda uri: holder.pop()
    with pytest.raises(ValidationError, match="2 columns") as info:
        list(loader({"id": sa.Integer}).load_rows())
    gc.collect()
    assert info.value.__traceback__ is not None
    assert conn() is None
