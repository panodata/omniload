"""The ``adbcbridge`` SQL backend against real databases.

Needs an ODBC driver manager and psqlodbc (``odbc`` marker), so it runs in the
Docker matrix lane only where those are installed. The PostgreSQL driver is
found by its registered name ``PostgreSQL Unicode``, or by the path in
``OMNILOAD_ODBC_DRIVER_POSTGRESQL``.
"""

import contextlib
import datetime as dt
import socket
import struct
import threading
import time
from decimal import Decimal

import pytest
import sqlalchemy

from omniload import run_ingest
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
    postgresql_uri,
)
from tests.warehouse.manager import registry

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


@pytest.fixture(scope="module")
def postgresql():
    with postgresql_database() as uri:
        yield uri


def _sample_table(engine, schema):
    """A table with the column types the backend has to get right."""
    with engine.begin() as conn:
        conn.exec_driver_sql(f"CREATE SCHEMA {schema}")
        conn.exec_driver_sql(
            f"""
            CREATE TABLE {schema}.input (
                id INTEGER PRIMARY KEY,
                val DOUBLE PRECISION,
                name VARCHAR(40),
                amount NUMERIC(10, 2),
                flag BOOLEAN,
                day DATE,
                seen TIMESTAMP(0),
                seen_tz TIMESTAMP(3) WITH TIME ZONE,
                updated_at TIMESTAMP
            )"""
        )
        conn.exec_driver_sql(
            f"""
            INSERT INTO {schema}.input VALUES
              (1, 1.5, 'héllo wörld', 12.34, true, '2024-02-29', '2024-02-29 13:45:10',
               '2024-02-29 15:45:10.123+02:00', '2022-01-01 00:00:00'),
              (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, '2022-01-02 00:00:00'),
              (3, 3.25, 'plain', 0.01, false, '1999-12-31', '1999-12-31 23:59:59',
               '1999-12-31 23:59:59.999+00', '2022-01-03 00:00:00')
            """
        )


def _rows(uri, query):
    return get_query_result(uri, query)


#: The end of a user name and a password, with what a connection string has to quote
#: or must not. psqlodbc URL-decodes a password outside braces (`p%41+q`).
CREDENTIALS = [
    ("", "p}q"),
    ("", "{pq}"),
    ("", "{pq"),
    ("", "a};b"),
    ("", "p;q"),
    ("", " pq "),
    ("", "p%41+q"),
    ("}", "plain"),
]


def _connects(
    source_uri: str, username: str, password: str, database: str | None = None
) -> None:
    url = sqlalchemy.make_url(source_uri).set(username=username, password=password)
    _select_one(url.set(database=database) if database else url)


def _select_one(url: sqlalchemy.URL) -> None:
    import adbcbridge

    with adbcbridge.connect(uri=odbc_uri_from_url(url), autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
            assert cur.fetchone() == (1,)


#: What a client sends first to ask for TLS, in place of its user name.
SSL_REQUEST = 80877103


def _messages(uri: str) -> list[bool]:
    """Which messages the driver sends a server without TLS ask for it.

    The server answers a request for TLS with ``N``, as one without it does, and
    takes the next message. The client sends its user name in plaintext then, unless
    it insists on TLS and hangs up.
    """
    import adbcbridge

    listener = socket.create_server(("127.0.0.1", 0))
    listener.settimeout(10)
    received: list[bool] = []

    def accept():
        with contextlib.suppress(OSError):
            connection, _ = listener.accept()
            with connection:
                connection.settimeout(10)
                while message := connection.recv(8):
                    asks = struct.unpack("!ii", message)[1] == SSL_REQUEST
                    received.append(asks)
                    if not asks:
                        return
                    connection.sendall(b"N")

    thread = threading.Thread(target=accept, daemon=True)
    thread.start()
    url = sqlalchemy.make_url(uri.format(port=listener.getsockname()[1]))
    with contextlib.suppress(Exception):
        adbcbridge.connect(uri=odbc_uri_from_url(url), autocommit=True)
    thread.join(20)
    listener.close()
    assert not thread.is_alive()
    return received


@needs_psqlodbc
@pytest.mark.parametrize(
    ("uri", "pgsslmode", "messages"),
    [
        ("postgresql://u:p@127.0.0.1:{port}/d", None, [True, False]),
        ("postgresql://u:p@127.0.0.1:{port}/d?sslmode=disable", None, [False]),
        ("postgresql://u:p@127.0.0.1:{port}/d", "require", [True]),
        (
            "postgresql://u:p@127.0.0.1:{port}/d?sslmode=prefer",
            "require",
            [True, False],
        ),
        ("crate://u@127.0.0.1:{port}/", None, [True, False]),
        ("crate://u@127.0.0.1:{port}/?ssl=true", None, [True]),
        ("crate://u@127.0.0.1:{port}/?sslmode=verify-full", None, [True]),
        # The dialect takes it as HTTPS, without falling back to HTTP.
        ("crate://u@127.0.0.1:{port}/?sslmode=prefer", None, [True]),
        # psqlodbc before 18.00.0007 reads a mode in another case as `disable`.
        ("postgresql://u:p@127.0.0.1:{port}/d?sslmode=Require", None, [True]),
        ("postgresql://u:p@127.0.0.1:{port}/d", "Verify-Full", [True]),
    ],
)
def test_the_driver_asks_for_tls_before_it_sends_credentials(
    monkeypatch, uri, pgsslmode, messages
):
    """`True` is a request for TLS, `False` the user name in plaintext."""
    if pgsslmode:
        monkeypatch.setenv("PGSSLMODE", pgsslmode)
    assert _messages(uri) == messages


@needs_psqlodbc
@pytest.mark.parametrize(("suffix", "password"), CREDENTIALS)
def test_postgresql_takes_credentials_as_they_are(suffix, password):
    source_uri = postgresql_uri()
    username = f"adbcbridge_{get_random_string(5)}{suffix}"
    engine = sqlalchemy.create_engine(source_uri)
    with engine.begin() as conn:
        conn.exec_driver_sql(
            f"CREATE ROLE \"{username}\" LOGIN PASSWORD '{password.replace('%', '%%')}'"
        )
    try:
        _connects(source_uri, username, password)
    finally:
        with engine.begin() as conn:
            conn.exec_driver_sql(f'DROP ROLE "{username}"')
        engine.dispose()


@needs_psqlodbc
def test_postgresql_takes_names_as_they_are():
    """A user name that ends in braces, and a database name with one."""
    source_uri = postgresql_uri()
    name = f"adbcbridge_{get_random_string(5)}"
    user, database = f"{name}{{a}}", f"{name}}}b"
    engine = sqlalchemy.create_engine(source_uri, isolation_level="AUTOCOMMIT")
    with engine.connect() as conn:
        conn.exec_driver_sql(f"CREATE ROLE \"{user}\" LOGIN PASSWORD 'pw'")
        conn.exec_driver_sql(f'CREATE DATABASE "{database}" OWNER "{user}"')
    try:
        _connects(source_uri, user, "pw", database)
    finally:
        with engine.connect() as conn:
            conn.exec_driver_sql(f'DROP DATABASE "{database}" WITH (FORCE)')
            conn.exec_driver_sql(f'DROP ROLE "{user}"')
        engine.dispose()


@needs_psqlodbc
def test_postgresql_host_and_port_in_the_query_string():
    url = sqlalchemy.make_url(postgresql_uri())
    # `URL.set` leaves a value given as None as it is.
    bare = url._replace(host=None, port=None)
    assert (bare.host, bare.port) == (None, None)
    _select_one(bare.update_query_dict({"host": str(url.host), "port": str(url.port)}))
    _select_one(bare.update_query_dict({"host": f"{url.host}:{url.port}"}))
    # Where the authority names another, the query string wins.
    elsewhere = url._replace(host="127.0.0.1", port=1)
    _select_one(
        elsewhere.update_query_dict({"host": str(url.host), "port": str(url.port)})
    )


@needs_psqlodbc
@pytest.mark.parametrize("dest", [registry.duckdb_destination], ids=["duckdb"])
def test_postgresql_reads_the_same_rows_as_the_pyarrow_backend(
    postgresql, dest, tmp_path
):
    """Differential: the ODBC route yields what the SQLAlchemy/Arrow route yields.

    The adbcBridge pin (0.1.3) exists because psqlodbc rendered `timestamptz` in the
    session's zone and an earlier release took that as UTC. The database's sessions
    are not in UTC, so that regression is what this test sees; the `+02:00` instant
    in the sample row is 13:45:10.123 UTC either way.
    """
    dest_uri = dest.start()
    schema = f"adbcbridge_diff_{get_random_string(5)}"
    engine = sqlalchemy.create_engine(postgresql)
    _sample_table(engine, schema)
    engine.dispose()
    _differential(postgresql, dest_uri, schema, tmp_path)


def _differential(source_uri, dest_uri, schema, tmp_path):
    for backend in ("pyarrow", "adbcbridge"):
        run_ingest(
            source_uri=source_uri,
            source_table=f"{schema}.input",
            dest_uri=dest_uri,
            dest_table=f"{schema}.out_{backend}",
            sql_backend=backend,
            progress="log",
            pipelines_dir=str(tmp_path / backend),
        )

    query = "select id, val, name, amount, flag, day, seen, seen_tz, updated_at from {} order by id"
    arrow_rows = _rows(dest_uri, query.format(f"{schema}.out_pyarrow"))
    odbc_rows = _rows(dest_uri, query.format(f"{schema}.out_adbcbridge"))
    assert len(odbc_rows) == 3
    assert odbc_rows == arrow_rows
    assert odbc_rows[0][2] == "héllo wörld"
    # The instant, not a session-zone wall clock: 15:45:10.123+02:00 is
    # 13:45:10.123Z.  Read as epoch milliseconds so the check does not depend on
    # the zone DuckDB renders `timestamptz` in either.
    assert _rows(
        dest_uri, f"select epoch_ms(seen_tz) from {schema}.out_adbcbridge where id = 1"
    ) == [(1709214310123,)]


def _load(source_uri, table, dest_uri, dest_table, backend="adbcbridge", **options):
    return invoke_ingest_command(
        source_uri, table, dest_uri, dest_table, sql_backend=backend, **options
    )


@needs_psqlodbc
def test_postgresql_values_the_driver_changes_load_as_with_the_pyarrow_backend(
    postgresql,
):
    """psqlodbc reads an infinite date as today's, for one, and says nothing."""
    dest_uri = duckdb_uri()
    schema = f"adbcbridge_values_{get_random_string(5)}"
    engine = sqlalchemy.create_engine(postgresql)
    with engine.begin() as conn:
        conn.exec_driver_sql(f"CREATE SCHEMA {schema}")
        conn.exec_driver_sql(f"CREATE DOMAIN {schema}.due AS DATE")
        conn.exec_driver_sql(
            f"""
            CREATE TABLE {schema}.input (
                id INTEGER PRIMARY KEY,
                day DATE,
                due {schema}.due,
                seen TIMESTAMP,
                seen_tz TIMESTAMP WITH TIME ZONE,
                exact NUMERIC,
                bits BIT(5),
                counts INTEGER[],
                prices NUMERIC[],
                code OID
            )"""
        )
        conn.exec_driver_sql(
            f"""
            INSERT INTO {schema}.input VALUES
              (1, 'infinity', 'infinity', 'infinity', 'infinity', 1.123456789,
               '10101', '{{1,NULL}}', '{{1.20,NaN}}', 4000000000),
              (2, '-infinity', '-infinity', '-infinity', '-infinity',
               -12345678901234567890123456789.123456789, '00000', '{{}}', '{{}}', 0),
              (3, '0001-01-01', '9999-12-31', '9999-12-31 23:59:59.999999',
               '1800-01-01 12:00:00.123456+05:30', 1.10000000000000, '00001',
               '{{{{1,2}},{{3,4}}}}', NULL, 7),
              (4, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
            """
        )
    engine.dispose()

    select = (
        "SELECT id, day, due, seen, epoch_us(seen_tz), exact, bits, counts::VARCHAR,"
        " prices::VARCHAR, code, typeof(day), typeof(seen), typeof(seen_tz),"
        " typeof(exact), typeof(bits), typeof(counts), typeof(code)"
        " FROM {} ORDER BY id"
    )
    loaded = {}
    for backend in ("pyarrow", "adbcbridge"):
        dest_table = f"{schema}.out_{backend}"
        result = _load(postgresql, f"{schema}.input", dest_uri, dest_table, backend)
        assert result.exit_code == 0, result.output
        loaded[backend] = _rows(dest_uri, select.format(dest_table))

    assert len(loaded["adbcbridge"]) == 4
    assert loaded["adbcbridge"] == loaded["pyarrow"]
    assert loaded["adbcbridge"][0][:7] == (
        1,
        dt.date.max,
        dt.date.max,
        dt.datetime.max,
        253402300799999999,
        Decimal("1.123456789"),
        "10101",
    )


@needs_psqlodbc
def test_postgresql_timestamps_keep_the_precision_they_declare(postgresql):
    dest_uri = duckdb_uri()
    schema = f"adbcbridge_units_{get_random_string(5)}"
    engine = sqlalchemy.create_engine(postgresql)
    with engine.begin() as conn:
        conn.exec_driver_sql(f"CREATE SCHEMA {schema}")
        conn.exec_driver_sql(
            f"CREATE TABLE {schema}.input"
            " (id INTEGER PRIMARY KEY, s TIMESTAMP(0), ms TIMESTAMP(3), us TIMESTAMP(6))"
        )
        conn.exec_driver_sql(
            f"INSERT INTO {schema}.input VALUES"
            " (1, '2024-02-29 13:45:10', '2024-02-29 13:45:10.123',"
            " '2024-02-29 13:45:10.123456'), (2, 'infinity', 'infinity', 'infinity')"
        )
    engine.dispose()
    result = _load(postgresql, f"{schema}.input", dest_uri, f"{schema}.output")
    assert result.exit_code == 0, result.output
    assert _rows(
        dest_uri,
        "SELECT typeof(s), typeof(ms), typeof(us), s::VARCHAR, ms::VARCHAR, us::VARCHAR"
        f" FROM {schema}.output ORDER BY id",
    ) == [
        (
            "TIMESTAMP_S",
            "TIMESTAMP_MS",
            "TIMESTAMP",
            "2024-02-29 13:45:10",
            "2024-02-29 13:45:10.123",
            "2024-02-29 13:45:10.123456",
        ),
        (
            "TIMESTAMP_S",
            "TIMESTAMP_MS",
            "TIMESTAMP",
            "9999-12-31 23:59:59",
            "9999-12-31 23:59:59.999",
            "9999-12-31 23:59:59.999999",
        ),
    ]


@needs_psqlodbc
def test_postgresql_a_column_over_a_domain_has_the_type_under_it(postgresql):
    """SQLAlchemy reflects a domain without the precision, zone or `[]` of its type."""
    dest_uri = duckdb_uri()
    schema = f'"adbcbridge domains {get_random_string(5)}"'
    other = f"adbcbridge_other_{get_random_string(5)}"
    engine = sqlalchemy.create_engine(postgresql)
    with engine.begin() as conn:
        for statement in (
            f"CREATE SCHEMA {schema}",
            f"CREATE SCHEMA {other}",
            f"CREATE DOMAIN {schema}.sized AS NUMERIC(20, 12)",
            f"CREATE DOMAIN {schema}.nested AS {schema}.sized",
            f"CREATE DOMAIN {schema}.unsized AS NUMERIC",
            f"CREATE DOMAIN {schema}.exact AS {schema}.unsized",
            f"CREATE DOMAIN {schema}.seen AS TIMESTAMP(3)",
            f"CREATE DOMAIN {schema}.seen_tz AS TIMESTAMP(3) WITH TIME ZONE",
            f"CREATE DOMAIN {schema}.prices AS NUMERIC(20, 12)[]",
            f"CREATE DOMAIN {schema}.amounts AS {schema}.sized[]",
            f"CREATE DOMAIN {schema}.bits AS BIT(5)",
            f"CREATE TABLE {schema}.input (id INTEGER, sized {schema}.sized,"
            f" nested {schema}.nested, unsized {schema}.unsized, exact {schema}.exact,"
            f" seen {schema}.seen,"
            f" seen_tz {schema}.seen_tz, prices {schema}.prices,"
            f" amounts {schema}.amounts, bits {schema}.bits)",
            f"INSERT INTO {schema}.input VALUES (1, 1.123456789012, 2.123456789012,"
            " 3.123456789, 6.123456789012, '2024-02-29 13:45:10.123', '2024-02-29 13:45:10.123+02',"
            " '{4.123456789012}', '{5.123456789012}', '10101')",
            # The types swapped, in a table of that name elsewhere and in one beside it:
            # whichever of two answers for a column came last, one would be wrong.
            f"CREATE TABLE {other}.input"
            f" (unsized {schema}.nested, nested {schema}.unsized)",
            f"CREATE TABLE {schema}.beside"
            f" (unsized {schema}.nested, nested {schema}.unsized)",
        ):
            conn.exec_driver_sql(statement)
    engine.dispose()

    dest_table = f"adbcbridge.domains_{get_random_string(5)}"
    table = f"{schema}.input".replace('"', "")
    result = _load(postgresql, table, dest_uri, dest_table)
    assert result.exit_code == 0, result.output
    names = (
        "sized",
        "nested",
        "unsized",
        "exact",
        "seen",
        "seen_tz",
        "prices",
        "amounts",
        "bits",
    )
    kinds = ", ".join(f"typeof({name})" for name in names)
    # dlt has no type for a domain, and takes any timestamp for an instant then.
    assert _rows(dest_uri, f"SELECT {kinds} FROM {dest_table}") == [
        (
            "DECIMAL(20,12)",
            "DECIMAL(20,12)",
            "DECIMAL(38,9)",
            # The driver has it as wide as the values are.
            "DECIMAL(28,12)",
            "TIMESTAMP WITH TIME ZONE",
            "TIMESTAMP WITH TIME ZONE",
            "VARCHAR",
            "VARCHAR",
            "VARCHAR",
        )
    ]
    assert _rows(
        dest_uri,
        "SELECT sized, nested, unsized, exact, epoch_ms(seen), epoch_ms(seen_tz),"
        f" prices, amounts, bits FROM {dest_table}",
    ) == [
        (
            Decimal("1.123456789012"),
            Decimal("2.123456789012"),
            Decimal("3.123456789"),
            Decimal("6.123456789012"),
            1709214310123,
            1709207110123,
            '["4.123456789012"]',
            '["5.123456789012"]',
            "10101",
        )
    ]


@needs_psqlodbc
def test_postgresql_the_suggested_query_quotes_the_table(postgresql):
    schema = f"Adbcbridge {get_random_string(5)}"
    engine = sqlalchemy.create_engine(postgresql)
    with engine.begin() as conn:
        conn.exec_driver_sql(f'CREATE SCHEMA "{schema}"')
        conn.exec_driver_sql(f'CREATE TABLE "{schema}"."Orders" (val NUMERIC)')
        conn.exec_driver_sql(f'INSERT INTO "{schema}"."Orders" VALUES (\'NaN\')')
    engine.dispose()
    result = _load(
        postgresql, f"{schema}.Orders", duckdb_uri(), "a.b", print_output=False
    )
    assert result.exit_code != 0
    assert f'AS <column> FROM "{schema}"."Orders"\'' in str(result.exception)


@needs_psqlodbc
@pytest.mark.parametrize(
    ("kind", "value", "text"),
    [
        ("DATE", "0044-03-15 BC", "0044-03-15 BC"),
        ("DATE", "10000-01-01", "10000-01-01"),
        ("TIMESTAMP", "0044-03-15 BC", "0044-03-15 00:00:00 BC"),
        ("TIMESTAMP", "10000-01-01", "10000-01-01 00:00:00"),
        ("TIMESTAMP WITH TIME ZONE", "0044-03-15 12:00+00 BC", None),
        ("NUMERIC", "NaN", "NaN"),
        ("NUMERIC", "1.1234567891", "1.1234567891"),
        ("NUMERIC", "123456789012345678901234567890", "123456789012345678901234567890"),
        # Arrow wraps these at 128 and at 256 bits, to another number that fits.
        (
            "NUMERIC",
            "12345678901234567890123456789012",
            "12345678901234567890123456789012",
        ),
        ("NUMERIC", str(2**256 - 1), str(2**256 - 1)),
        ("NUMERIC(10, 2)", "NaN", "NaN"),
        ("TIME", "24:00:00", "24:00:00"),
    ],
)
def test_postgresql_a_value_without_a_counterpart_fails_and_a_query_reads_it(
    postgresql, kind, value, text
):
    """The error names the column and a query with a cast, which loads the value."""
    dest_uri = duckdb_uri()
    table = f"public.adbcbridge_misfit_{get_random_string(5)}"
    dest_table = f"adbcbridge.{table.partition('.')[2]}"
    engine = sqlalchemy.create_engine(postgresql)
    with engine.begin() as conn:
        conn.exec_driver_sql(f"CREATE TABLE {table} (id INTEGER, val {kind})")
        conn.exec_driver_sql(f"INSERT INTO {table} VALUES (1, '{value}')")
    engine.dispose()

    result = _load(postgresql, table, dest_uri, dest_table, print_output=False)
    assert result.exit_code != 0
    message = str(result.exception)
    assert "column 'val'" in message or "for column val" in message
    assert f"query:SELECT ..., <column>::text AS <column> FROM {table}'" in message

    query = f"query:SELECT id, val::text AS val FROM {table}"
    result = _load(postgresql, query, dest_uri, dest_table)
    assert result.exit_code == 0, result.output
    ((loaded,),) = _rows(dest_uri, f"SELECT val FROM {dest_table}")
    assert loaded == text if text else loaded.endswith(" BC")


@needs_psqlodbc
def test_postgresql_a_limit_follows_the_order_of_the_column_and_not_of_its_text(
    postgresql,
):
    """The text of the cursor column has another name, or `ORDER BY` would sort it."""
    dest_uri = duckdb_uri()
    schema = f"adbcbridge_order_{get_random_string(5)}"
    engine = sqlalchemy.create_engine(postgresql)
    with engine.begin() as conn:
        conn.exec_driver_sql(f"CREATE SCHEMA {schema}")
        conn.exec_driver_sql(f"CREATE TABLE {schema}.input (amount NUMERIC)")
        conn.exec_driver_sql(f"INSERT INTO {schema}.input VALUES (100), (9), (10)")
    engine.dispose()
    result = _load(
        postgresql,
        f"{schema}.input",
        dest_uri,
        f"{schema}.output",
        inc_strategy="append",
        inc_key="amount",
        sql_limit=2,
    )
    assert result.exit_code == 0, result.output
    assert _rows(dest_uri, f"SELECT amount FROM {schema}.output ORDER BY amount") == [
        (9,),
        (10,),
    ]


@needs_psqlodbc
def test_postgresql_incremental_append_through_the_cli(tmp_path):
    source_uri = postgresql_uri()
    dest_uri = duckdb_uri()
    schema = f"adbcbridge_append_{get_random_string(5)}"
    engine = sqlalchemy.create_engine(source_uri)
    _sample_table(engine, schema)

    def run():
        res = invoke_ingest_command(
            source_uri,
            f"{schema}.input",
            dest_uri,
            f"{schema}.output",
            "append",
            "updated_at",
            sql_backend="adbcbridge",
        )
        assert res.exit_code == 0, res.stderr

    def output():
        return _rows(dest_uri, f"select id, name from {schema}.output order by id")

    run()
    assert [r[0] for r in output()] == [1, 2, 3]

    # A second run with nothing new appends nothing.
    run()
    assert [r[0] for r in output()] == [1, 2, 3]

    # A row past the cursor arrives; an older one does not.
    with engine.begin() as conn:
        conn.exec_driver_sql(
            f"INSERT INTO {schema}.input VALUES"
            " (4, 4.0, 'four', 4.00, true, '2024-01-04', '2024-01-04 00:00:00',"
            " '2024-01-04 00:00:00+00', '2022-01-04 00:00:00'),"
            " (0, 0.0, 'late', 0.00, false, '2021-01-01', '2021-01-01 00:00:00',"
            " '2021-01-01 00:00:00+00', '2021-12-31 00:00:00')"
        )
    engine.dispose()
    run()
    assert [r[0] for r in output()] == [1, 2, 3, 4]


@needs_psqlodbc
def test_postgresql_merge_with_primary_key(tmp_path):
    source_uri = postgresql_uri()
    dest_uri = duckdb_uri()
    schema = f"adbcbridge_merge_{get_random_string(5)}"
    engine = sqlalchemy.create_engine(source_uri)
    _sample_table(engine, schema)

    def run():
        run_ingest(
            source_uri=source_uri,
            source_table=f"{schema}.input",
            dest_uri=dest_uri,
            dest_table=f"{schema}.output",
            incremental_strategy="merge",
            incremental_key="updated_at",
            primary_key=["id"],
            sql_backend="adbcbridge",
            progress="log",
            pipelines_dir=str(tmp_path / "pipelines"),
        )

    run()
    with engine.begin() as conn:
        conn.exec_driver_sql(
            f"UPDATE {schema}.input SET name = 'renamed', updated_at = '2022-02-01' WHERE id = 3"
        )
    engine.dispose()
    run()
    rows = _rows(dest_uri, f"select id, name from {schema}.output order by id")
    assert rows == [(1, "héllo wörld"), (2, None), (3, "renamed")]


@needs_psqlodbc
def test_postgresql_small_pages_and_a_limit(tmp_path):
    """page_size drives the Arrow batch size; sql_limit reaches the compiled query."""
    source_uri = postgresql_uri()
    dest_uri = duckdb_uri()
    schema = f"adbcbridge_pages_{get_random_string(5)}"
    engine = sqlalchemy.create_engine(source_uri)
    with engine.begin() as conn:
        conn.exec_driver_sql(f"CREATE SCHEMA {schema}")
        conn.exec_driver_sql(
            f"CREATE TABLE {schema}.input AS SELECT i AS id, md5(i::text) AS name"
            " FROM generate_series(1, 1000) i"
        )
    engine.dispose()

    run_ingest(
        source_uri=source_uri,
        source_table=f"{schema}.input",
        dest_uri=dest_uri,
        dest_table=f"{schema}.paged",
        sql_backend="adbcbridge",
        page_size=7,
        progress="log",
        pipelines_dir=str(tmp_path / "paged"),
    )
    assert _rows(dest_uri, f"select count(*), max(id) from {schema}.paged") == [
        (1000, 1000)
    ]

    run_ingest(
        source_uri=source_uri,
        source_table=f"{schema}.input",
        dest_uri=dest_uri,
        dest_table=f"{schema}.limited",
        sql_backend="adbcbridge",
        sql_limit=25,
        progress="log",
        pipelines_dir=str(tmp_path / "limited"),
    )
    assert _rows(dest_uri, f"select count(*) from {schema}.limited") == [(25,)]


def test_postgresql_custom_query_still_uses_sqlalchemy():
    """A `query:` source is row-oriented by design, whatever backend is named.

    Run in a subprocess to cover the CLI in an independent interpreter.
    """
    source_uri = postgresql_uri()
    dest_uri = duckdb_uri()
    schema = f"adbcbridge_query_{get_random_string(5)}"
    engine = sqlalchemy.create_engine(source_uri)
    _sample_table(engine, schema)
    engine.dispose()
    res = invoke_ingest_command(
        source_uri,
        f"query:select id, name from {schema}.input where id > 1",
        dest_uri,
        f"{schema}.q",
        sql_backend="adbcbridge",
        run_in_subprocess=True,
    )
    assert res.exit_code == 0, res.stderr
    assert _rows(dest_uri, f"select id from {schema}.q order by id") == [(2,), (3,)]


@pytest.fixture(scope="module")
def cratedb():
    with cratedb_with_both_ports() as service:
        yield service


@needs_psqlodbc
def test_cratedb_connects_through_the_derived_string(cratedb):
    """With TLS where the server offers it, and none here."""
    import adbcbridge

    uri = odbc_uri_from_url(cratedb["wire"])
    assert "SSLmode=prefer;" in uri
    with adbcbridge.connect(uri=uri, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
            assert cur.fetchone() == (1,)


@needs_psqlodbc
def test_cratedb_over_the_postgresql_wire(cratedb, monkeypatch, tmp_path):
    """CrateDB: the driver's ODBC route reads where the native ADBC path stops."""
    dest_uri = duckdb_uri()
    engine = sqlalchemy.create_engine(cratedb["http"])
    with engine.begin() as conn:
        conn.exec_driver_sql(
            "CREATE TABLE doc.adbcbridge_input (id INTEGER PRIMARY KEY, val DOUBLE,"
            " name TEXT, updated_at TIMESTAMP)"
        )
        conn.exec_driver_sql(
            "INSERT INTO doc.adbcbridge_input VALUES (1, 1.5, 'héllo wörld', '2022-01-01'),"
            " (2, NULL, NULL, '2022-01-02'), (3, 3.25, 'plain', '2022-01-03')"
        )
        conn.exec_driver_sql("REFRESH TABLE doc.adbcbridge_input")
    engine.dispose()

    monkeypatch.setenv("OMNILOAD_SQL_ODBC_URI", cratedb["odbc_uri"])
    res = invoke_ingest_command(
        cratedb["http"],
        "doc.adbcbridge_input",
        dest_uri,
        "crate.output",
        "append",
        "updated_at",
        sql_backend="adbcbridge",
    )
    assert res.exit_code == 0, res.stderr
    rows = _rows(dest_uri, "select id, val, name from crate.output order by id")
    assert rows == [(1, 1.5, "héllo wörld"), (2, None, None), (3, 3.25, "plain")]


def _drop_login(conn, name):
    """Drop a login, which SQL Server refuses until its closed session has ended."""
    sessions = "SELECT COUNT(*) FROM sys.dm_exec_sessions WHERE login_name = ?"
    deadline = time.monotonic() + 10
    while conn.exec_driver_sql(sessions, (name,)).scalar():
        if time.monotonic() > deadline:
            break
        time.sleep(0.05)
    conn.exec_driver_sql(f"DROP LOGIN [{name}]")


@needs_mssql
@pytest.mark.parametrize(("suffix", "password"), CREDENTIALS)
def test_mssql_takes_credentials_as_they_are(suffix, password):
    source_uri = mssql_uri()
    username = f"adbcbridge_{get_random_string(5)}{suffix}"
    engine = sqlalchemy.create_engine(source_uri)
    quoted = f"[{username}]"
    with engine.begin() as conn:
        conn.exec_driver_sql(
            f"CREATE LOGIN {quoted} WITH PASSWORD = N'{password}', CHECK_POLICY = OFF"
        )
        database = conn.exec_driver_sql("SELECT DB_NAME()").scalar()
        if database != "master":
            conn.exec_driver_sql(f"CREATE USER {quoted} FOR LOGIN {quoted}")
    try:
        _connects(source_uri, username, password)
    finally:
        with engine.begin() as conn:
            if database != "master":
                conn.exec_driver_sql(f"DROP USER {quoted}")
            _drop_login(conn, username)
        engine.dispose()


@needs_mssql
def test_mssql_takes_names_as_they_are():
    """A user name that starts with a brace, and a database name with one."""
    source_uri = mssql_uri()
    name = f"adbcbridge_{get_random_string(5)}"
    user, database = f"[{{{name}}}]", f"[{name}}}b]"
    engine = sqlalchemy.create_engine(source_uri, isolation_level="AUTOCOMMIT")
    with engine.connect() as conn:
        conn.exec_driver_sql(f"CREATE DATABASE {database}")
        conn.exec_driver_sql(
            f"CREATE LOGIN {user} WITH PASSWORD = N'pw', CHECK_POLICY = OFF"
        )
        home = conn.exec_driver_sql("SELECT DB_NAME()").scalar()
        conn.exec_driver_sql(
            f"USE {database}; CREATE USER {user} FOR LOGIN {user}; USE [{home}]"
        )
    try:
        _connects(source_uri, user[1:-1], "pw", database[1:-1])
    finally:
        with engine.connect() as conn:
            conn.exec_driver_sql(
                f"ALTER DATABASE {database} SET SINGLE_USER WITH ROLLBACK IMMEDIATE"
            )
            conn.exec_driver_sql(f"DROP DATABASE {database}")
            _drop_login(conn, user[1:-1])
        engine.dispose()


@needs_mssql
def test_mssql_reads_the_same_rows_as_the_sqlalchemy_backend(tmp_path):
    source_uri = mssql_uri()
    dest_uri = duckdb_uri()
    schema = f"adbcbridge_{get_random_string(5)}"
    engine = sqlalchemy.create_engine(source_uri)
    with engine.begin() as conn:
        conn.exec_driver_sql(f"CREATE SCHEMA {schema}")
        conn.exec_driver_sql(
            f"CREATE TABLE {schema}.input (id INT PRIMARY KEY, val FLOAT, name NVARCHAR(40),"
            " amount DECIMAL(10, 2), flag BIT, day DATE, seen DATETIME2(3), updated_at DATETIME2)"
        )
        conn.exec_driver_sql(
            f"INSERT INTO {schema}.input VALUES"
            " (1, 1.5, N'héllo wörld', 12.34, 1, '2024-02-29', '2024-02-29 13:45:10.123', '2022-01-01'),"
            " (2, NULL, NULL, NULL, NULL, NULL, NULL, '2022-01-02'),"
            " (3, 3.25, N'plain', 0.01, 0, '1999-12-31', '1999-12-31 23:59:59.999', '2022-01-03')"
        )
    engine.dispose()
    for backend in ("sqlalchemy", "adbcbridge"):
        run_ingest(
            source_uri=source_uri,
            source_table=f"{schema}.input",
            dest_uri=dest_uri,
            dest_table=f"{schema}.out_{backend}",
            sql_backend=backend,
            progress="log",
            pipelines_dir=str(tmp_path / backend),
        )
    query = (
        "select id, val, name, amount, flag, day, seen, updated_at from {} order by id"
    )
    assert _rows(dest_uri, query.format(f"{schema}.out_adbcbridge")) == _rows(
        dest_uri, query.format(f"{schema}.out_sqlalchemy")
    )
