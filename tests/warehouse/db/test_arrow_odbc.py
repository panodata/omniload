"""The ``arrow_odbc`` SQL backend against real databases and their ODBC drivers.

Most tests compare with a backend that reads Python rows, so a value the ODBC route
changes shows as a difference, whichever of the driver, arrow-odbc and the loader
changed it. Everything but the loader's own batches goes through the command line.
"""

import datetime as dt
import re
from decimal import Decimal
from urllib.parse import quote

import dlt
import pytest
import sqlalchemy as sa
from dlt.sources.sql_database import sql_table
from sqlalchemy.exc import OperationalError

from omniload.source.sql_database.arrow_odbc import (
    BACKEND_NAME,
    ArrowOdbcTableLoader,
    register,
)
from omniload.source.sql_database.odbc import odbc_uri_from_url
from tests.util import invoke_ingest_command
from tests.util.common import get_random_string
from tests.util.db import get_query_result
from tests.util.odbc import (
    cratedb_with_both_ports,
    duckdb_uri,
    mssql_uri,
    needs_mssql,
    needs_psqlodbc,
    postgresql_database,
    psqlodbc_driver,
)

pytestmark = pytest.mark.odbc


@pytest.fixture(scope="module", autouse=True)
def _no_tls_environment():
    """The derived string reads libpq's environment, which the host may set.

    So does psycopg2 in the module's database fixture, which is set up after this one.
    """
    with pytest.MonkeyPatch.context() as patch:
        for name in ("PGSSLMODE", "PGSSLROOTCERT", "REQUESTS_CA_BUNDLE"):
            patch.delenv(name, raising=False)
        yield


# Past the size psqlodbc gives text unless told otherwise, for `TEXT` too.
LONG_TEXT = "long wörds " * 10_000


def execute(uri, *statements):
    engine = sa.create_engine(uri, poolclass=sa.NullPool)
    with engine.begin() as conn:
        for statement in statements:
            conn.exec_driver_sql(statement)
    engine.dispose()


def load(source_uri, table, dest_table, backend=BACKEND_NAME, **options):
    """Run `omniload ingest` into DuckDB, and fail with its output if it does."""
    result = invoke_ingest_command(
        source_uri, table, duckdb_uri(), dest_table, sql_backend=backend, **options
    )
    assert result.exit_code == 0, result.output
    return result


def columns(dest_table):
    """The names and types of a loaded table, without dlt's own columns."""
    schema, table = dest_table.split(".")
    return get_query_result(
        duckdb_uri(),
        "SELECT column_name, data_type FROM information_schema.columns "
        f"WHERE table_schema = '{schema}' AND table_name = '{table}' "
        "AND column_name NOT LIKE '_dlt%' ORDER BY column_name",
    )


def rows(dest_table, select="*", order="id"):
    if select == "*":
        select = ", ".join(f'"{name}"' for name, _ in columns(dest_table))
    engine = sa.create_engine(duckdb_uri(), poolclass=sa.NullPool)
    try:
        with engine.connect() as conn:
            # DuckDB before 2.0 turns an instant into the session's zone through
            # pytz, which fails past the year 9999 in a zone east of UTC.
            conn.exec_driver_sql("SET TimeZone = 'UTC'")
            return conn.exec_driver_sql(
                f"SELECT {select} FROM {dest_table} ORDER BY {order}"
            ).fetchall()
    finally:
        engine.dispose()


def batches(source_uri, schema, table, **options):
    """The Arrow tables the loader yields, before a destination sees them."""
    register()
    return list(
        sql_table(
            credentials=source_uri,
            schema=schema,
            table=table,
            backend=BACKEND_NAME,  # ty: ignore[invalid-argument-type]
            **options,
        )
    )


@pytest.fixture
def pages(monkeypatch):
    """The ids of each batch the driver returns, before dlt filters any of them out."""
    seen = []
    load_rows = ArrowOdbcTableLoader.load_rows

    def spy(self, *args, **kwargs):
        for batch in load_rows(self, *args, **kwargs):
            seen.append(batch.column("id").to_pylist())
            yield batch

    monkeypatch.setattr(ArrowOdbcTableLoader, "load_rows", spy)
    return seen


@pytest.fixture(scope="module")
def postgresql():
    with postgresql_database() as uri:
        yield uri


@pytest.fixture(scope="module")
def mssql():
    """The shared SQL Server, and a schema of this module's own."""
    uri = mssql_uri()
    schema = f"arrow_odbc_{get_random_string(5)}"
    execute(uri, f"CREATE SCHEMA {schema}")
    return uri, schema


# --- the same rows as a backend that reads Python rows ------------------------


@needs_psqlodbc
def test_postgresql_reads_the_same_rows_as_the_pyarrow_backend(postgresql):
    execute(
        postgresql,
        "CREATE DOMAIN closing_day AS DATE",
        "CREATE DOMAIN code_bits AS BIT(3)",
        """
        CREATE TABLE types (
            id INTEGER PRIMARY KEY, small SMALLINT, big BIGINT, single REAL,
            twofold DOUBLE PRECISION, amount NUMERIC(10, 2), exact NUMERIC,
            flag BOOLEAN, name VARCHAR(40), unsized VARCHAR, long TEXT, day DATE,
            clock TIME, seen TIMESTAMP(0), seen_us TIMESTAMP,
            seen_tz TIMESTAMP(3) WITH TIME ZONE, lasted INTERVAL, token UUID,
            payload BYTEA, bits BIT(5), list INTEGER[],
            amounts NUMERIC(6, 2)[], doc JSONB, price MONEY, object OID,
            closing closing_day, code code_bits, txn XID, command CID,
            clock_tz TIMETZ
        )""",
        f"""
        INSERT INTO types VALUES
          (1, -7, 9007199254740993, 0.1, 0.1, 12.34, 1.123456789, true, 'héllo 世界',
           '{LONG_TEXT}', '{LONG_TEXT}', '2024-02-29', '13:45:10.123456',
           '2024-02-29 13:45:10', '2024-02-29 13:45:10.123456',
           '2024-02-29 15:45:10.123+02:00', '1 day 02:03:04.5',
           '6f1f1a5e-0c4b-4c1e-9a53-3f0b6e1c2d4a', '\\x00ff10', '10101',
           '{{1,NULL}}', '{{1.20,NULL}}', '{{"a": [1]}}', '-1234567.89', 4000000000, 'infinity',
           '101', '4294967295', '7', '13:45:10.5+02'),
          (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
           NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
           NULL, NULL, NULL, NULL, NULL),
          (3, 7, -1, 1e30, 1e300, -99999999.99, -5, false, '', '', '', '9999-12-31',
           '00:00:00', '0001-01-01 00:00:00', '9999-12-31 23:59:59.999999',
           '1999-12-31 23:59:59.999-05:30', '-03:00:00',
           '00000000-0000-0000-0000-00000000000A', '', '00000', '{{}}', '{{}}', 'null', '0', 0,
           '-infinity', '010', '3', '0', '00:00:00-05:30'),
          (4, 0, 0, 0, 0, 0, 0, true, 'endless', '', '', 'infinity', '23:59:59',
           'infinity', '-infinity', 'infinity', '0', NULL, NULL, NULL, NULL, NULL, NULL,
           NULL, NULL, NULL, NULL, NULL, NULL, NULL)""",
    )
    load(postgresql, "public.types", "arrow_odbc_pg.reference", backend="pyarrow")
    load(postgresql, "public.types", "arrow_odbc_pg.types")

    assert columns("arrow_odbc_pg.types") == columns("arrow_odbc_pg.reference")
    loaded = rows("arrow_odbc_pg.types")
    assert len(loaded) == 4
    assert loaded == rows("arrow_odbc_pg.reference")
    # Both could be wrong in the same way, so what went wrong on this route before is
    # also compared with what the table holds.
    assert rows(
        "arrow_odbc_pg.types",
        "epoch_ms(seen_tz), twofold, exact, length(long), length(unsized), lasted,"
        " closing, object, doc IS NULL, code, txn",
    )[0] == (
        1709214310123,
        0.1,
        Decimal("1.123456789"),
        len(LONG_TEXT),
        len(LONG_TEXT),
        "1 day 02:03:04.5",
        dt.date(9999, 12, 31),
        4000000000,
        False,
        "101",
        "4294967295",
    )
    assert rows("arrow_odbc_pg.types", "doc IS NULL")[2] == (True,)


@needs_psqlodbc
def test_postgresql_domains_keep_the_type_of_the_driver(postgresql):
    """dlt reflects no type for a column over a domain, as for any under `minimal`.

    The `pyarrow` backend takes a type from the first values instead.
    """
    execute(
        postgresql,
        "CREATE DOMAIN price AS NUMERIC(6, 2)",
        "CREATE DOMAIN counts AS INTEGER[]",
        "CREATE TABLE domains (id INTEGER PRIMARY KEY, price price, counts counts)",
        "INSERT INTO domains VALUES (1, 1234.5, '{1,NULL}'), (2, NULL, NULL)",
    )
    load(postgresql, "public.domains", "arrow_odbc_pg.domains")
    assert columns("arrow_odbc_pg.domains") == [
        ("counts", "VARCHAR"),
        ("id", "BIGINT"),
        ("price", "VARCHAR"),
    ]
    assert rows("arrow_odbc_pg.domains", "price, counts") == [
        ("1234.50", "[1,null]"),
        (None, None),
    ]


@needs_psqlodbc
def test_postgresql_keeps_the_end_of_a_day(postgresql, monkeypatch):
    """Python has no time of 24:00 and shows it as midnight, so DuckDB renders it."""
    execute(
        postgresql,
        "CREATE TABLE day_end (id INTEGER PRIMARY KEY, clock TIME)",
        "INSERT INTO day_end VALUES (1, '24:00:00')",
        "CREATE TABLE day_end_tz (id INTEGER PRIMARY KEY, clock TIMETZ)",
        "INSERT INTO day_end_tz VALUES (1, '24:00:00+00')",
    )
    load(postgresql, "public.day_end", "arrow_odbc_pg.day_end")
    assert rows("arrow_odbc_pg.day_end", "clock::VARCHAR") == [("24:00:00",)]
    load(postgresql, "public.day_end", "arrow_odbc_pg.day_end_ref", backend="pyarrow")
    assert rows("arrow_odbc_pg.day_end_ref", "clock::VARCHAR") == [("00:00:00",)]

    # As the incremental key it would be stored as midnight, and load twice.
    cursor = dlt.sources.incremental("clock")
    with pytest.raises(Exception, match="'clock' holds a time of 24:00:00"):
        batches(postgresql, "public", "day_end", incremental=cursor)

    with pytest.raises(Exception, match="Column 'clock' arrived.*24:00:00"):
        batches(postgresql, "public", "day_end_tz", reflection_level="full")
    monkeypatch.setenv("OMNILOAD_SQL_REFLECTION_LEVEL", "minimal")
    load(postgresql, "public.day_end_tz", "arrow_odbc_pg.day_end_tz")
    assert rows("arrow_odbc_pg.day_end_tz", "clock") == [("24:00:00+00",)]


@needs_psqlodbc
def test_postgresql_a_time_with_an_offset_is_no_incremental_key(postgresql):
    """Stored without it, 13:45+02 would be 13:45 UTC, and skip a later 14:00+02."""
    execute(
        postgresql,
        "CREATE TABLE offsets (id INTEGER PRIMARY KEY, clock TIMETZ)",
        "INSERT INTO offsets VALUES (1, '13:45:10+02')",
    )
    cursor = dlt.sources.incremental("clock")
    with pytest.raises(Exception, match="'clock' is a time with an offset"):
        batches(postgresql, "public", "offsets", incremental=cursor)


@needs_psqlodbc
@pytest.mark.parametrize(
    ("kind", "level"), [("amount_key", "full"), ("NUMERIC", "minimal")]
)
def test_postgresql_a_number_that_loads_as_text_is_no_incremental_key(
    postgresql, kind, level
):
    """dlt would take `9` for later than `100`, and drop the latter."""
    execute(
        postgresql,
        "DROP TABLE IF EXISTS text_keys",
        "DROP DOMAIN IF EXISTS amount_key",
        "CREATE DOMAIN amount_key AS NUMERIC(10, 2)",
        f"CREATE TABLE text_keys (id INTEGER PRIMARY KEY, val {kind})",
        "INSERT INTO text_keys VALUES (1, 9), (2, 10)",
    )
    cursor = dlt.sources.incremental("val")
    with pytest.raises(Exception, match="'val' loads as text"):
        batches(
            postgresql,
            "public",
            "text_keys",
            incremental=cursor,
            reflection_level=level,
        )


@needs_psqlodbc
@pytest.mark.parametrize("rows", [2, 0], ids=["rows", "empty"])
@pytest.mark.parametrize("level", ["minimal", "full"])
@pytest.mark.parametrize("kind", ["progress", "citext"])
def test_postgresql_text_of_another_order_is_no_incremental_key(
    postgresql, kind, level, rows
):
    """An enum sorts as it is declared, and `citext` without regard to case.

    An empty table is refused as well, or the first run would pass and a later fail.
    """
    execute(
        postgresql,
        "CREATE EXTENSION IF NOT EXISTS citext",
        "DROP TABLE IF EXISTS ordered_keys",
        "DROP TYPE IF EXISTS progress",
        "CREATE TYPE progress AS ENUM ('pending', 'active')",
        f"CREATE TABLE ordered_keys (id INTEGER PRIMARY KEY, val {kind})",
        *(
            ["INSERT INTO ordered_keys VALUES (1, 'pending'), (2, 'active')"]
            * bool(rows)
        ),
    )
    options = {"reflection_level": level}
    loaded = batches(postgresql, "public", "ordered_keys", **options)
    assert sum(batch.num_rows for batch in loaded) == rows
    cursor = dlt.sources.incremental("val")
    with pytest.raises(Exception, match="'val' loads as text"):
        batches(postgresql, "public", "ordered_keys", incremental=cursor, **options)


@needs_psqlodbc
@pytest.mark.parametrize(
    ("method", "connects"), [("scram-sha-256", True), ("password", False)]
)
def test_postgresql_a_sign_in_requirement_reaches_libpq(postgresql, method, connects):
    """The URI's `require_auth` goes to psqlodbc's libpq, as to psycopg's.

    The server asks for SCRAM, so a requirement of a cleartext password fails both.
    """
    import arrow_odbc

    uri = sa.make_url(postgresql).update_query_dict({"require_auth": method})

    def through_the_dialect():
        with sa.create_engine(uri, poolclass=sa.NullPool).connect() as conn:
            return conn.exec_driver_sql("SELECT 1").scalar()

    def through_odbc():
        conn = arrow_odbc.connect(odbc_uri_from_url(uri))
        return next(iter(conn.read_arrow_batches("SELECT 1"))).column(0)[0].as_py()

    if connects:
        assert through_the_dialect() == through_odbc() == 1
    else:
        refused = "authentication method requirement"
        with pytest.raises(OperationalError, match=refused):
            through_the_dialect()
        with pytest.raises(arrow_odbc.Error, match=refused):
            through_odbc()


@needs_psqlodbc
@pytest.mark.parametrize("value", ["a}b", "a'b", "a\\b", "a b;c", "a%41+b", "a}}b{"])
def test_a_libpq_value_reaches_libpq_as_the_uri_gives_it(value):
    """psqlodbc unbraces `pqopt` and libpq unquotes it, to the URI's own value.

    libpq refuses a `channel_binding` it does not know, naming the value it read,
    before it connects, so no server is needed.
    """
    import arrow_odbc

    uri = f"postgresql://u@127.0.0.1:1/d?channel_binding={quote(value)}"
    with pytest.raises(arrow_odbc.Error) as caught:
        arrow_odbc.connect(odbc_uri_from_url(uri))
    assert f'channel_binding value: "{value}"' in str(caught.value)


@needs_mssql
@pytest.mark.parametrize("level", ["minimal", "full"])
def test_mssql_a_uuid_is_no_incremental_key(mssql, level):
    """SQL Server compares its last group first, and its text the first one."""
    uri, schema = mssql
    execute(
        uri,
        f"DROP TABLE IF EXISTS {schema}.uuid_keys",
        f"CREATE TABLE {schema}.uuid_keys (id INT PRIMARY KEY, val UNIQUEIDENTIFIER)",
        f"INSERT INTO {schema}.uuid_keys VALUES"
        " (1, 'ffffffff-0000-4000-8000-000000000001'),"
        " (2, '11111111-0000-4000-8000-000000000002')",
    )
    options = {"reflection_level": level}
    assert batches(uri, schema, "uuid_keys", **options)[0].num_rows == 2
    cursor = dlt.sources.incremental("val")
    with pytest.raises(Exception, match="'val' loads as text"):
        batches(uri, schema, "uuid_keys", incremental=cursor, **options)


@needs_mssql
@pytest.mark.parametrize("rows", [2, 0], ids=["rows", "empty"])
def test_mssql_a_rowversion_is_no_incremental_key(mssql, rows):
    """Refused in the first run, as the second could not send the stored bytes.

    Also when the table is empty, where the first run reads no row.
    """
    uri, schema = mssql
    table = f"versions_{rows}"
    execute(
        uri,
        f"DROP TABLE IF EXISTS {schema}.{table}",
        f"CREATE TABLE {schema}.{table} (id INT PRIMARY KEY, val ROWVERSION)",
        *([f"INSERT INTO {schema}.{table} (id) VALUES (1), (2)"] * bool(rows)),
    )
    assert sum(batch.num_rows for batch in batches(uri, schema, table)) == rows
    cursor = dlt.sources.incremental("val")
    with pytest.raises(Exception, match="'val' is binary"):
        batches(uri, schema, table, incremental=cursor)


@needs_psqlodbc
def test_postgresql_types_without_a_counterpart_load_as_its_text(postgresql):
    execute(
        postgresql,
        "CREATE EXTENSION hstore",
        "CREATE TABLE texts AS SELECT 1 AS id,"
        " INTERVAL '1 year 2 mons 3 days' AS lasted, int4range(1, 5) AS span,"
        " hstore('a', '1') AS pairs",
    )
    load(postgresql, "public.texts", "arrow_odbc_pg.texts")
    assert rows("arrow_odbc_pg.texts", "lasted, span, pairs") == [
        ("1 year 2 mons 3 days", "[1,5)", '"a"=>"1"')
    ]


@needs_mssql
def test_mssql_reads_the_same_rows_as_the_backends_that_read_python_rows(mssql):
    uri, schema = mssql
    execute(
        uri,
        f"""
        CREATE TABLE {schema}.types (
            id INT PRIMARY KEY, big BIGINT, single REAL, twofold FLOAT,
            amount NUMERIC(10, 2), flag BIT, name NVARCHAR(40), long NVARCHAR(MAX),
            day DATE, clock TIME, legacy DATETIME, short SMALLDATETIME,
            seen DATETIME2(0), seen_100ns DATETIME2(7), seen_tz DATETIMEOFFSET(3),
            token UNIQUEIDENTIFIER, payload VARBINARY(MAX)
        )""",
        f"""
        INSERT INTO {schema}.types VALUES
          (1, 9007199254740993, 0.1, 0.1, 12.34, 1, N'héllo 世界', N'{LONG_TEXT}',
           '2024-02-29', '13:45:10.1234567', '2024-02-29T13:45:10.123',
           '2024-02-29T13:45:00', '2024-02-29 13:45:10', '2024-02-29 13:45:10.1234567',
           '2024-02-29 15:45:10.123 +02:00', '6f1f1a5e-0c4b-4c1e-9a53-3f0b6e1c2d4a',
           0x00ff10),
          (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
           NULL, NULL, NULL, NULL),
          (3, -1, 1e30, 1e300, -0.01, 0, N'', N'', '9999-12-31', '00:00:00',
           '1753-01-01', '1900-01-01', '0001-01-01', '9999-12-31 23:59:59.9999999',
           '1999-12-31 23:59:59.999 -05:30', '00000000-0000-0000-0000-00000000000A',
           0x00)""",
    )
    target = "arrow_odbc_ms"
    load(uri, f"{schema}.types", f"{target}.types")
    loaded = rows(f"{target}.types")
    assert len(loaded) == 3
    for reference in ("pyarrow", "sqlalchemy"):
        load(uri, f"{schema}.types", f"{target}.{reference}", backend=reference)
        assert columns(f"{target}.types") == columns(f"{target}.{reference}")
        assert loaded == rows(f"{target}.{reference}")
    assert rows(f"{target}.types", "epoch_ms(seen_tz), twofold, length(long), token")[
        0
    ] == (
        1709214310123,
        0.1,
        len(LONG_TEXT),
        "6f1f1a5e-0c4b-4c1e-9a53-3f0b6e1c2d4a",
    )


@needs_mssql
def test_mssql_an_unsigned_number_loads_without_a_type_from_dlt(mssql, monkeypatch):
    """The driver's own type of a `tinyint` is an unsigned one, which dlt cannot load."""
    uri, schema = mssql
    execute(
        uri,
        f"CREATE TABLE {schema}.tiny (id INT PRIMARY KEY, val TINYINT)",
        f"INSERT INTO {schema}.tiny VALUES (1, 200), (2, 0), (3, NULL)",
    )
    monkeypatch.setenv("OMNILOAD_SQL_REFLECTION_LEVEL", "minimal")
    load(uri, f"{schema}.tiny", "arrow_odbc_ms.tiny")
    assert rows("arrow_odbc_ms.tiny", "val") == [(200,), (0,), (None,)]


# --- incremental cursors ------------------------------------------------------

# Per cursor type: the column type, then a first value, the stored cursor, a later
# value, and one before the cursor that a run resuming from it must not read.
POSTGRESQL_CURSORS = {
    "bits": ("VARBIT(4)", "001", "01", "1", "0011"),
    "date": ("DATE", "2022-01-01", "2022-01-02", "2022-01-03", "2021-12-31"),
    "double": ("DOUBLE PRECISION", "0.1", "0.3", "0.7", "0.2"),
    "integer": ("INTEGER", "1", "20", "100", "3"),
    "numeric": ("NUMERIC(12, 4)", "1.5", "20.25", "100.125", "3"),
    "text": ("TEXT", "a", "世", "界", "b"),
    "time": ("TIME", "01:00:00", "02:00:00.123456", "02:00:00.123457", "01:30:00"),
    "timestamp": (
        "TIMESTAMP",
        "2022-01-01 00:00:00",
        "2022-01-02 00:00:00.123456",
        "2022-01-02 00:00:00.123457",
        "2022-01-02 00:00:00.123455",
    ),
    # One hour apart, in three zones: wall time orders them another way.
    "timestamptz": (
        "TIMESTAMP WITH TIME ZONE",
        "2022-01-01 00:00:00+00:00",
        "2022-01-02 12:00:00+02:00",
        "2022-01-02 06:00:00-05:00",
        "2022-01-02 18:00:00+09:00",
    ),
    "uuid": (
        "UUID",
        "11111111-0000-4000-8000-00000000000a",
        "aaaaaaaa-0000-4000-8000-00000000000a",
        "ffffffff-0000-4000-8000-00000000000a",
        "22222222-0000-4000-8000-00000000000a",
    ),
}
MSSQL_CURSORS = {
    "date": ("DATE", "2022-01-01", "2022-01-02", "2022-01-03", "2021-12-31"),
    "datetime": (
        "DATETIME",
        "2022-01-01T00:00:00",
        "2022-01-02T00:00:00.123",
        "2022-01-02T00:00:00.127",
        "2022-01-02T00:00:00.120",
    ),
    "datetime2": (
        "DATETIME2",
        "2022-01-01 00:00:00",
        # The seventh digit is not loaded, and the row is not loaded twice for it.
        "2022-01-02 00:00:00.1234567",
        "2022-01-02 00:00:00.1234577",
        "2022-01-02 00:00:00.1234557",
    ),
    "datetimeoffset": (
        "DATETIMEOFFSET",
        "2022-01-01 00:00:00 +00:00",
        "2022-01-02 12:00:00 +02:00",
        "2022-01-02 06:00:00 -05:00",
        "2022-01-02 18:00:00 +09:00",
    ),
    "integer": ("INT", "1", "20", "100", "3"),
    "numeric": ("NUMERIC(12, 4)", "1.5", "20.25", "100.125", "3"),
    # Bound as narrow text, these characters become `?`, which sorts before `b`.
    "nvarchar": ("NVARCHAR(20)", "a", "世", "界", "b"),
    "smalldatetime": (
        "SMALLDATETIME",
        "2022-01-01T00:00:00",
        "2022-01-02T00:00:00",
        "2022-01-02T00:01:00",
        "2022-01-01T23:59:00",
    ),
    "time": ("TIME", "01:00:00", "02:00:00.123456", "02:00:00.123457", "01:30:00"),
}


def append_twice(uri, table, dest_table, kind, values, literal, pages):
    """Load two rows, then a row past the cursor beside one before it."""
    first, stored, later, earlier = (literal.format(value) for value in values)
    execute(uri, f"CREATE TABLE {table} (id INT PRIMARY KEY, val {kind})")
    # An empty table takes the key's checks too, and loads nothing.
    empty = batches(uri, *table.split("."), incremental=dlt.sources.incremental("val"))
    assert sum(batch.num_rows for batch in empty) == 0
    execute(uri, f"INSERT INTO {table} VALUES (1, {first}), (2, {stored})")

    def run():
        load(uri, table, dest_table, inc_strategy="append", inc_key="val")
        return [row[0] for row in rows(dest_table, "id")]

    assert run() == [1, 2]
    # Nothing new: the row at the cursor is read again and not loaded again.
    pages.clear()
    assert run() == [1, 2]
    assert pages == [[2]]
    execute(uri, f"INSERT INTO {table} VALUES (3, {later}), (4, {earlier})")
    pages.clear()
    assert run() == [1, 2, 3]
    # dlt would drop the fourth row too, had the database returned it.
    assert [sorted(page) for page in pages] == [[2, 3]]


@needs_psqlodbc
@pytest.mark.parametrize("cursor", POSTGRESQL_CURSORS)
def test_postgresql_resumes_from_the_stored_cursor(postgresql, cursor, pages):
    kind, *values = POSTGRESQL_CURSORS[cursor]
    append_twice(
        postgresql,
        f"public.cursor_{cursor}",
        f"arrow_odbc_pg.cursor_{cursor}",
        # The order of code points, whatever collation the image has.
        f'{kind} COLLATE "C"' if cursor == "text" else kind,
        values,
        "'{}'",
        pages,
    )


@needs_mssql
@pytest.mark.parametrize("cursor", MSSQL_CURSORS)
def test_mssql_resumes_from_the_stored_cursor(mssql, cursor, pages):
    uri, schema = mssql
    kind, *values = MSSQL_CURSORS[cursor]
    append_twice(
        uri,
        f"{schema}.cursor_{cursor}",
        f"arrow_odbc_ms.cursor_{cursor}",
        f"{kind} COLLATE Latin1_General_100_BIN2" if cursor == "nvarchar" else kind,
        values,
        "N'{}'" if cursor == "nvarchar" else "'{}'",
        pages,
    )


# Two first values, one that follows them in a language's collation, and the rows a
# second run ends with. By code point, `C` comes before `a`.
COLLATED_KEYS = {
    "mixed_case": ("a", "B", "C", [1, 2]),
    "iso_dates": ("2024-01-01", "2024-01-02", "2024-02-01", [1, 2, 3]),
}


def append_to_a_collated_key(uri, table, dest_table, kind, values, backend):
    """The rows two runs load, with a later value added between them."""
    first, second, later = values
    execute(
        uri,
        f"DROP TABLE IF EXISTS {table}",
        f"CREATE TABLE {table} (id INT PRIMARY KEY, val {kind})",
        f"INSERT INTO {table} VALUES (1, '{first}'), (2, '{second}')",
    )
    options = {"backend": backend, "inc_strategy": "append", "inc_key": "val"}
    load(uri, table, dest_table, **options)
    execute(uri, f"INSERT INTO {table} VALUES (3, '{later}')")
    in_order = get_query_result(uri, f"SELECT id FROM {table} ORDER BY val")
    assert [row[0] for row in in_order] == [1, 2, 3]
    load(uri, table, dest_table, **options)
    return [row[0] for row in rows(dest_table, "id")]


@needs_psqlodbc
@pytest.mark.parametrize("backend", [BACKEND_NAME, "pyarrow"])
@pytest.mark.parametrize("key", COLLATED_KEYS)
def test_postgresql_a_text_key_is_compared_by_code_point(postgresql, key, backend):
    """dlt compares the values, whichever backend read them, so each skips the same."""
    *values, loaded = COLLATED_KEYS[key]
    table = f"collated_{key}"
    assert loaded == append_to_a_collated_key(
        postgresql,
        f"public.{table}",
        f"arrow_odbc_pg.{table}_{backend}",
        'TEXT COLLATE "en-x-icu"',
        values,
        backend,
    )


@needs_mssql
@pytest.mark.parametrize("backend", [BACKEND_NAME, "pyarrow"])
@pytest.mark.parametrize("key", COLLATED_KEYS)
def test_mssql_a_text_key_is_compared_by_code_point(mssql, key, backend):
    """In the collation SQL Server has by default."""
    uri, schema = mssql
    *values, loaded = COLLATED_KEYS[key]
    table = f"collated_{key}"
    assert loaded == append_to_a_collated_key(
        uri,
        f"{schema}.{table}",
        f"arrow_odbc_ms.{table}_{backend}",
        "NVARCHAR(20)",
        values,
        backend,
    )


@needs_psqlodbc
def test_an_interval_bounds_the_read_on_both_ends(postgresql):
    """Two values in one query, so their order counts."""
    execute(
        postgresql,
        "CREATE TABLE bounded AS SELECT i AS id, "
        "TIMESTAMPTZ '2022-01-01 00:00+00' + i * INTERVAL '1 day' AS seen "
        "FROM generate_series(0, 9) i",
    )
    load(
        postgresql,
        "public.bounded",
        "arrow_odbc_pg.bounded",
        inc_strategy="append",
        inc_key="seen",
        interval_start="2022-01-03",
        interval_end="2022-01-05",
    )
    assert rows("arrow_odbc_pg.bounded", "id") == [(2,), (3,), (4,)]


@needs_psqlodbc
def test_limited_runs_do_not_skip_a_row(postgresql):
    """Each run reads the next rows in the order of the cursor, not of its text."""
    execute(
        postgresql,
        "CREATE TABLE limited AS SELECT i AS id, i::NUMERIC(10, 0) AS val "
        "FROM unnest(ARRAY[1, 2, 3, 10, 20]) i",
    )

    def run():
        load(
            postgresql,
            "public.limited",
            "arrow_odbc_pg.limited",
            inc_strategy="append",
            inc_key="val",
            sql_limit=3,
        )
        return [row[0] for row in rows("arrow_odbc_pg.limited", "id")]

    assert run() == [1, 2, 3]
    assert run() == [1, 2, 3, 10, 20]


# --- strategies, pages and limits ---------------------------------------------


@needs_psqlodbc
def test_merge_updates_a_row_by_its_uuid(postgresql):
    """The key is spelled as the other backends spell it, in whatever run."""
    execute(
        postgresql,
        "CREATE TABLE merged (id UUID PRIMARY KEY, name TEXT, seen TIMESTAMP)",
        "INSERT INTO merged VALUES"
        " ('6f1f1a5e-0c4b-4c1e-9a53-3f0b6e1c2d4a', 'one', '2022-01-01'),"
        " ('7f1f1a5e-0c4b-4c1e-9a53-3f0b6e1c2d4a', 'two', '2022-01-02')",
    )

    def run(backend):
        load(
            postgresql,
            "public.merged",
            "arrow_odbc_pg.merged",
            backend=backend,
            inc_strategy="merge",
            inc_key="seen",
            primary_key="id",
        )
        return rows("arrow_odbc_pg.merged", "name", order="name")

    assert run("pyarrow") == [("one",), ("two",)]
    execute(
        postgresql,
        "UPDATE merged SET name = 'renamed', seen = '2022-02-01' WHERE name = 'one'",
    )
    assert run(BACKEND_NAME) == [("renamed",), ("two",)]


@needs_psqlodbc
def test_postgresql_small_pages_and_a_limit(postgresql, monkeypatch, pages):
    execute(
        postgresql,
        "CREATE TABLE paged AS SELECT i AS id, md5(i::text) AS name "
        "FROM generate_series(1, 100) i",
    )
    monkeypatch.setenv("OMNILOAD_PAGE_SIZE", "2")
    load(postgresql, "public.paged", "arrow_odbc_pg.paged", sql_limit=3)
    assert rows("arrow_odbc_pg.paged", "count(*)", order="1") == [(3,)]
    assert [len(page) for page in pages] == [2, 1]


@needs_mssql
def test_mssql_small_pages_and_a_limit(mssql, monkeypatch, pages):
    uri, schema = mssql
    execute(
        uri,
        f"SELECT value AS id INTO {schema}.paged FROM generate_series(1, 100)",
    )
    monkeypatch.setenv("OMNILOAD_PAGE_SIZE", "2")
    load(uri, f"{schema}.paged", "arrow_odbc_ms.paged", sql_limit=3)
    assert rows("arrow_odbc_ms.paged", "count(*)", order="1") == [(3,)]
    assert [len(page) for page in pages] == [2, 1]


@needs_psqlodbc
@pytest.mark.parametrize("strategy", ["replace", "cdc"])
def test_an_empty_source_leaves_the_destination_as_pyarrow_does(postgresql, strategy):
    table = f"emptied_{strategy}"
    execute(
        postgresql,
        f"CREATE TABLE {table} (id INTEGER PRIMARY KEY)",
        f"INSERT INTO {table} VALUES (1), (2)",
    )

    def run(backend):
        load(
            postgresql,
            f"public.{table}",
            f"arrow_odbc_pg.{table}_{backend}",
            backend=backend,
            inc_strategy=strategy,
            primary_key="id",
        )
        return rows(f"arrow_odbc_pg.{table}_{backend}")

    assert run(BACKEND_NAME) == run("pyarrow") == [(1,), (2,)]
    execute(postgresql, f"DELETE FROM {table}")
    assert run(BACKEND_NAME) == run("pyarrow")


# --- values that do not fit ---------------------------------------------------


@needs_psqlodbc
@pytest.mark.parametrize(
    ("kind", "value"),
    [
        ("NUMERIC", "1.123456789012"),
        ("NUMERIC(10, 2)", "NaN"),
        ("DATE", "0044-03-15 BC"),
        ("DATE", "10000-01-01"),
        ("TIMESTAMP", "10000-01-01"),
        ("TIMESTAMP WITH TIME ZONE", "0044-03-15 BC"),
    ],
)
def test_a_value_dlt_has_no_room_for_fails_instead_of_changing(postgresql, kind, value):
    table = f"misfit_{get_random_string(5)}"
    execute(
        postgresql,
        f"CREATE TABLE {table} (id INTEGER PRIMARY KEY, val {kind})",
        f"INSERT INTO {table} VALUES (1, '{value}')",
    )
    result = invoke_ingest_command(
        postgresql,
        f"public.{table}",
        duckdb_uri(),
        f"arrow_odbc_pg.{table}",
        sql_backend=BACKEND_NAME,
        print_output=False,
    )
    assert result.exit_code != 0
    assert "Column 'val'" in str(result.exception)


# As `decimal(38, 9)`, Arrow turns each of these into another number.
WRAPPED = [
    "6722340452780759740568693517716367",
    "-6722340452780759740568693517716367",
    str(2**256 - 1),
    "55309848196823748152541994920.7209673502",
    "9.825905988946105594442533227903845117104764108718",
]


@needs_psqlodbc
@pytest.mark.parametrize(
    ("kind", "columns"),
    [
        ("NUMERIC", None),
        ("NUMERIC", "Total:decimal"),
        ("TEXT", "Total:decimal"),
        ("any_number", "Total:decimal"),
    ],
)
def test_postgresql_a_number_that_does_not_fit_fails_the_read(
    postgresql, kind, columns
):
    execute(
        postgresql,
        "DROP DOMAIN IF EXISTS any_number CASCADE",
        "CREATE DOMAIN any_number AS NUMERIC",
    )
    for number in WRAPPED:
        table = f"wrapped_{get_random_string(5)}"
        execute(
            postgresql,
            f'CREATE TABLE {table} (id INTEGER PRIMARY KEY, "Total" {kind})',
            f"INSERT INTO {table} VALUES (1, 1.5), (2, NULL), (3, {number})",
        )
        result = invoke_ingest_command(
            postgresql,
            f"public.{table}",
            duckdb_uri(),
            f"arrow_odbc_pg.{table}",
            sql_backend=BACKEND_NAME,
            columns=columns,
            print_output=False,
        )
        assert result.exit_code != 0, number
        assert "Column 'Total' holds a number" in str(result.exception)


@needs_psqlodbc
def test_postgresql_a_number_loads_the_way_the_message_names(postgresql):
    table = f"public.way_out_{get_random_string(5)}"
    target = table.replace("public", "arrow_odbc_pg")
    values = ", ".join(f"({i}, {number})" for i, number in enumerate(WRAPPED))
    execute(
        postgresql,
        f'CREATE TABLE {table} (id INTEGER PRIMARY KEY, "Total" NUMERIC)',
        f"INSERT INTO {table} VALUES {values}",
    )
    result = invoke_ingest_command(
        postgresql,
        table,
        duckdb_uri(),
        target,
        sql_backend=BACKEND_NAME,
        print_output=False,
    )
    ((backend, hint),) = re.findall(
        r"--sql-backend (\w+) --columns (\w+:\w+)", str(result.exception)
    )
    load(postgresql, table, target, backend=backend, columns=hint)
    assert [value for (value,) in rows(target, "total")] == WRAPPED


@needs_psqlodbc
def test_postgresql_a_number_that_fits_is_exact(postgresql):
    largest = f"{'9' * 29}.{'9' * 9}"
    numbers = [largest, f"-{largest}", "0.000000001", f"1.5{'0' * 60}", "0"]
    values = ", ".join(f"({i}, {number}, {i})" for i, number in enumerate(numbers))
    execute(
        postgresql,
        "CREATE TABLE fits (id INTEGER PRIMARY KEY, val NUMERIC, wide NUMERIC(38, 0))",
        f"INSERT INTO fits VALUES {values}, (5, NULL, {WRAPPED[0]})",
    )
    load(postgresql, "public.fits", "arrow_odbc_pg.fits")
    assert rows("arrow_odbc_pg.fits", "val, wide") == [
        *((Decimal(number), i) for i, number in enumerate(numbers)),
        (None, Decimal(WRAPPED[0])),
    ]


@needs_psqlodbc
def test_a_connection_string_given_as_is_reads_the_same_numbers(
    postgresql, monkeypatch
):
    """psqlodbc left to itself cuts such a numeric to six decimals."""
    execute(
        postgresql,
        "CREATE TABLE given (id INTEGER PRIMARY KEY, val NUMERIC)",
        "INSERT INTO given VALUES (1, 1.12345678)",
    )
    url = sa.make_url(postgresql)
    monkeypatch.setenv(
        "OMNILOAD_SQL_ODBC_URI",
        f"Driver={{{psqlodbc_driver()}}};Server={url.host};Port={url.port};"
        f"Database={url.database};Uid={url.username};Pwd={url.password};",
    )
    # The string derived from the source URI would fail.
    monkeypatch.setenv("OMNILOAD_ODBC_DRIVER_POSTGRESQL", "no such driver")
    load(postgresql, "public.given", "arrow_odbc_pg.given")
    assert rows("arrow_odbc_pg.given", "val") == [(Decimal("1.12345678"),)]


@needs_psqlodbc
def test_postgresql_text_over_the_limit_fails_instead_of_being_cut(
    postgresql, monkeypatch
):
    execute(
        postgresql,
        "CREATE TABLE oversized (id INTEGER PRIMARY KEY, val TEXT)",
        "INSERT INTO oversized VALUES (1, repeat('x', 5000))",
    )
    check_the_limit(
        postgresql, "public.oversized", "arrow_odbc_pg.oversized", monkeypatch
    )


@needs_mssql
def test_mssql_text_over_the_limit_fails_instead_of_being_cut(mssql, monkeypatch):
    uri, schema = mssql
    execute(
        uri,
        f"CREATE TABLE {schema}.oversized (id INT PRIMARY KEY, val NVARCHAR(MAX))",
        f"INSERT INTO {schema}.oversized VALUES "
        "(1, REPLICATE(CAST('x' AS NVARCHAR(MAX)), 5000))",
    )
    check_the_limit(uri, f"{schema}.oversized", "arrow_odbc_ms.oversized", monkeypatch)


@needs_psqlodbc
def test_postgresql_bytes_over_the_limit_fail_instead_of_being_cut(
    postgresql, monkeypatch
):
    execute(
        postgresql,
        "CREATE TABLE oversized_bytes (id INTEGER PRIMARY KEY, val BYTEA)",
        "INSERT INTO oversized_bytes VALUES (1, decode(repeat('ab', 5000), 'hex'))",
    )
    check_the_limit(
        postgresql,
        "public.oversized_bytes",
        "arrow_odbc_pg.oversized_bytes",
        monkeypatch,
        setting="OMNILOAD_ARROW_ODBC_MAX_BINARY_SIZE",
        length="octet_length(val)",
    )


@needs_psqlodbc
def test_a_read_buffer_that_does_not_fit_in_memory_is_an_error(postgresql, monkeypatch):
    """It aborted the process. 256 TiB is past what a process can address."""
    execute(postgresql, "CREATE TABLE endless (val TEXT)")
    monkeypatch.setenv("OMNILOAD_ARROW_ODBC_MAX_TEXT_SIZE", str(1 << 30))
    with pytest.raises(Exception, match="not enough memory for the read buffer"):
        batches(
            postgresql,
            "public",
            "endless",
            chunk_size=1 << 18,
            backend_kwargs={"max_bytes_per_batch": 1 << 60},
        )


def check_the_limit(
    uri,
    table,
    dest_table,
    monkeypatch,
    setting="OMNILOAD_ARROW_ODBC_MAX_TEXT_SIZE",
    length="length(val)",
):
    monkeypatch.setenv(setting, "4096")
    result = invoke_ingest_command(
        uri,
        table,
        duckdb_uri(),
        dest_table,
        sql_backend=BACKEND_NAME,
        print_output=False,
    )
    assert result.exit_code != 0
    assert setting in str(result.exception)

    monkeypatch.setenv(setting, "5000")
    load(uri, table, dest_table)
    assert rows(dest_table, length, order="1") == [(5000,)]


@needs_mssql
def test_a_datetime2_is_cut_to_microseconds_before_dlt_sees_it(mssql):
    uri, schema = mssql
    execute(
        uri,
        f"CREATE TABLE {schema}.precise (id INT PRIMARY KEY, val DATETIME2(7))",
        f"INSERT INTO {schema}.precise VALUES (1, '2022-01-01 00:00:00.1234567')",
    )
    (batch,) = batches(
        uri, schema, "precise", incremental=dlt.sources.incremental("val")
    )
    (value,) = batch.column("val").to_pylist()
    assert value.replace(tzinfo=None) == dt.datetime(2022, 1, 1, 0, 0, 0, 123456)


@needs_mssql
@pytest.mark.parametrize("kind", ["DATETIME", "SMALLDATETIME"])
def test_mssql_a_bound_finer_than_its_column_still_reads(mssql, kind):
    """A start in microseconds, as the Python API takes one, for a coarser type."""
    uri, schema = mssql
    table = f"coarse_{kind.lower()}"
    execute(
        uri,
        f"CREATE TABLE {schema}.{table} (id INT PRIMARY KEY, val {kind})",
        f"INSERT INTO {schema}.{table} VALUES"
        " (1, '2022-01-01T00:00:00'), (2, '2022-01-01T00:01:00')",
    )
    start = dt.datetime(2022, 1, 1, 0, 0, 0, 123456)
    loaded = batches(
        uri,
        schema,
        table,
        incremental=dlt.sources.incremental("val", initial_value=start),
    )
    assert [row["id"] for batch in loaded for row in batch.to_pylist()] == [2]


# --- other sources ------------------------------------------------------------


def test_a_custom_query_is_still_read_with_sqlalchemy(postgresql, monkeypatch):
    """Its connection string is never used, so it does not have to work."""
    monkeypatch.setenv("OMNILOAD_SQL_ODBC_URI", "Driver={no such driver};")
    load(
        postgresql,
        "query:SELECT i AS id FROM generate_series(1, 2) i",
        "arrow_odbc_pg.query",
    )
    assert rows("arrow_odbc_pg.query", "id") == [(1,), (2,)]


@pytest.fixture(scope="module")
def cratedb():
    with cratedb_with_both_ports() as service:
        yield service


@needs_psqlodbc
def test_cratedb_over_the_postgresql_wire(cratedb, monkeypatch, pages):
    monkeypatch.setenv("OMNILOAD_SQL_ODBC_URI", cratedb["odbc_uri"])
    table, target = "doc.arrow_odbc_input", "arrow_odbc_crate"
    execute(
        cratedb["http"],
        f"CREATE TABLE {table} (id INTEGER PRIMARY KEY, val DOUBLE, name TEXT,"
        " amount NUMERIC(10, 2), exact NUMERIC(20, 8), wide NUMERIC(38, 9),"
        " flag BOOLEAN, doc OBJECT, seen TIMESTAMP, seen_tz TIMESTAMP WITH TIME ZONE)",
        f"INSERT INTO {table} VALUES"
        " (1, 0.1, 'héllo 世界', 12.34, 1.12345678,"
        " 12345678901234567890123456789.123456789, true, {a=1}, '2022-01-01',"
        " '2022-01-01T12:00:00+02:00'),"
        " (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, '9999-12-31',"
        " '2022-01-02T12:00:00+02:00')",
        f"REFRESH TABLE {table}",
    )

    def run(backend):
        load(
            cratedb["http"],
            table,
            f"{target}.{backend}",
            backend=backend,
            inc_strategy="append",
            inc_key="seen_tz",
        )
        # CrateDB's own client reads a numeric as a float, which cannot hold this one.
        kept = [name for name, _ in columns(f"{target}.{backend}") if name != "wide"]
        return rows(f"{target}.{backend}", ", ".join(kept))

    assert len(run(BACKEND_NAME)) == 2
    assert run(BACKEND_NAME) == run("pyarrow")
    execute(
        cratedb["http"],
        f"INSERT INTO {table} VALUES"
        " (3, 1, 'later', 0, 0, 0, true, NULL, '2022-01-03',"
        " '2022-01-02T06:00:00-05:00'),"
        " (4, 1, 'earlier', 0, 0, 0, true, NULL, '2022-01-03',"
        " '2022-01-02T18:00:00+09:00')",
        f"REFRESH TABLE {table}",
    )
    assert [row[0] for row in rows(f"{target}.pyarrow", "id")] == [1, 2]
    pages.clear()
    loaded = run(BACKEND_NAME)
    # dlt would drop the fourth row too, had the database returned it.
    assert [sorted(page) for page in pages] == [[2, 3]]
    assert loaded == run("pyarrow")
    assert [row[0] for row in rows(f"{target}.{BACKEND_NAME}", "id")] == [1, 2, 3]
    assert rows(f"{target}.{BACKEND_NAME}", "epoch_ms(seen_tz), name, exact, wide")[
        0
    ] == (
        1641031200000,
        "héllo 世界",
        Decimal("1.12345678"),
        Decimal("12345678901234567890123456789.123456789"),
    )


@needs_psqlodbc
def test_cratedb_rows_of_many_sized_text_columns_fit_the_read_buffer(
    cratedb, monkeypatch
):
    """The driver describes each at the size limit, 130 MiB a row, past the floor."""
    size = 1024 * 1024
    monkeypatch.setenv(
        "OMNILOAD_SQL_ODBC_URI",
        f"{cratedb['odbc_uri']}MaxVarcharSize={size};MaxLongVarcharSize={size};",
    )
    table, width = "doc.arrow_odbc_wide", 130
    definitions = ", ".join(f"c{i} VARCHAR(15)" for i in range(width))
    values = ", ".join(f"'v{i}'" for i in range(width))
    execute(
        cratedb["http"],
        f"CREATE TABLE {table} (id INTEGER PRIMARY KEY, {definitions})",
        f"INSERT INTO {table} VALUES (1, {values})",
        f"REFRESH TABLE {table}",
    )
    load(cratedb["http"], table, "arrow_odbc_crate.wide")
    (row,) = rows("arrow_odbc_crate.wide", "c0, c129")
    assert row == ("v0", "v129")


@needs_psqlodbc
def test_cratedb_values_that_would_change_are_refused(cratedb, monkeypatch):
    monkeypatch.setenv("OMNILOAD_SQL_ODBC_URI", cratedb["odbc_uri"])
    table = "doc.arrow_odbc_refused"
    execute(
        cratedb["http"],
        f"CREATE TABLE {table} (id INTEGER PRIMARY KEY, list ARRAY(INTEGER),"
        " docs ARRAY(OBJECT), vector FLOAT_VECTOR(2), seen TIMESTAMP)",
        # The first millisecond of the year 10000.
        f"INSERT INTO {table} VALUES (1, [1, 2], [{{a=1}}], [1.5, 2], 253402300800000)",
        f"REFRESH TABLE {table}",
    )

    def failure(excluded=None):
        result = invoke_ingest_command(
            cratedb["http"],
            table,
            duckdb_uri(),
            "arrow_odbc_crate.refused",
            sql_backend=BACKEND_NAME,
            sql_exclude_columns=excluded,
            print_output=False,
        )
        assert result.exit_code != 0
        return str(result.exception)

    assert "Column 'list' is an array" in failure()
    assert "Column 'docs' is an array" in failure(excluded="list")
    assert "Column 'vector' is an array" in failure(excluded="list,docs")
    assert "Column 'seen'" in failure(excluded="list,docs,vector")
    load(
        cratedb["http"],
        table,
        "arrow_odbc_crate.refused",
        sql_exclude_columns="list,docs,vector,seen",
    )
    assert rows("arrow_odbc_crate.refused") == [(1,)]
