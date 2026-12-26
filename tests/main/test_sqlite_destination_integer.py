"""SQLite and Turso destinations keep all digits of an integer in a decimal column."""

import sqlite3
from contextlib import closing
from decimal import Decimal

import dlt
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import sqlalchemy as sa
from dlt.destinations.impl.sqlalchemy.type_mapper import SqlalchemyTypeMapper

from omniload import run_ingest
from omniload.source.sql_database.sqlite import ExactNumeric
from omniload.target.mysql import MySqlDestination
from omniload.target.sqlite import SqliteDestination, type_mapper
from omniload.target.turso import TursoDestination

LARGE = 1234567890123456789

SQL_TYPES = ["DECIMAL(19, 0)", "DECIMAL(38, 2)", "NUMERIC"]

INTEGERS = [
    LARGE,
    LARGE - 1,
    -LARGE,
    2**53 - 1,
    2**53,
    2**53 + 1,
    -(2**53) - 1,
    2**63 - 1,
    -(2**63),
    0,
    7,
    -7,
]


@pytest.fixture
def load(tmp_path):
    """Load `source.db` or another source, and return the columns after `id`."""

    def run(scheme="sqlite", source_uri=None, **options):
        if scheme == "turso":
            pytest.importorskip("turso")
        run_ingest(
            source_uri=source_uri or f"sqlite:///{tmp_path}/source.db",
            source_table="" if source_uri else "main.input",
            dest_uri=f"{scheme}:///{tmp_path}/dest.db",
            dest_table="main.output",
            progress="log",
            pipelines_dir=str(tmp_path / "pipelines"),
            **options,
        )
        return stored(tmp_path / "dest.db")

    return run


def query(path, statement):
    with closing(sqlite3.connect(path)) as conn:
        return conn.execute(statement).fetchall()


def stored(path):
    """Return the numbers per row of `output`, without the columns of dlt."""
    names = [row[1] for row in query(path, "PRAGMA table_info(output)")]
    columns = ", ".join(name for name in names if name.startswith("c"))
    rows = query(path, f"SELECT {columns} FROM output ORDER BY id")
    return [row[0] if len(row) == 1 else row for row in rows]


@pytest.fixture
def insert(tmp_path):
    """Append to the table `input` of `source.db`, with the ids going up."""

    def run(values, *sql_types):
        sql_types = sql_types or ("DECIMAL(19, 0)",)
        columns = ", ".join(f"c{index} {name}" for index, name in enumerate(sql_types))
        places = ", ".join(["?1"] * len(sql_types))
        with closing(sqlite3.connect(tmp_path / "source.db")) as conn, conn:
            conn.execute(f"CREATE TABLE IF NOT EXISTS input (id INTEGER, {columns})")
            for value in values:
                conn.execute(
                    f"INSERT INTO input SELECT count(*), {places} FROM input", [value]
                )

    return run


def undo_the_fix(patch):
    """Use the column types of dlt, as an earlier release did."""
    patch.setattr(type_mapper, "ExactNumeric", sa.Numeric)


both_backends = pytest.mark.parametrize("backend", ["pyarrow", "sqlalchemy"])
both_schemes = pytest.mark.parametrize("scheme", ["sqlite", "turso"])


@both_backends
@pytest.mark.parametrize(
    "scheme, options",
    [
        ("sqlite", {"incremental_strategy": "append"}),
        ("sqlite", {"incremental_strategy": "replace"}),
        ("sqlite", {"incremental_strategy": "merge", "primary_key": ["c0"]}),
        ("sqlite", {"incremental_strategy": "delete+insert", "incremental_key": "id"}),
        ("turso", {"incremental_strategy": "append"}),
        ("turso", {"incremental_strategy": "replace"}),
    ],
)
def test_an_integer_in_a_decimal_column_is_stored_exactly(
    insert, load, backend, scheme, options
):
    insert([*INTEGERS, None], *SQL_TYPES)
    rows = load(scheme, sql_backend=backend, **options)
    assert rows == [(value,) * len(SQL_TYPES) for value in [*INTEGERS, None]]


@both_backends
@both_schemes
def test_any_other_number_is_stored_as_before(
    insert, load, monkeypatch, backend, scheme
):
    options = {"sql_backend": backend, "incremental_strategy": "replace"}
    numbers = [0.1, -1.25, 2.5, 1234567890123.45, 1234567890123456.78, None]
    insert(numbers, "DECIMAL(19, 0)", "DECIMAL(38, 2)")
    with monkeypatch.context() as earlier:
        undo_the_fix(earlier)
        expected = load(scheme, **options)
    assert expected[1][1] == -1.25
    assert repr(load(scheme, **options)) == repr(expected)


@both_schemes
@pytest.mark.parametrize("scale", [0, 2])
def test_a_source_that_is_no_database_is_stored_exactly(tmp_path, load, scheme, scale):
    # SQLite has no integer beyond 64 bits, and keeps a floating-point number.
    numbers = [*INTEGERS, 2**63, 12345678901234567890123, None]
    values = pa.array(
        [None if number is None else Decimal(number) for number in numbers],
        pa.decimal128(38, scale),
    )
    table = pa.table({"id": range(len(numbers)), "c0": values})
    pq.write_table(table, tmp_path / "input.parquet")
    rows = load(scheme, source_uri=f"file://{tmp_path}/input.parquet")
    assert rows == [*INTEGERS, 2.0**63, 1.2345678901234568e22, None]


@both_backends
def test_a_merge_tells_large_keys_apart(tmp_path, insert, load, backend):
    """One floating-point number stands for both keys."""
    options = {
        "sql_backend": backend,
        "incremental_strategy": "merge",
        "primary_key": ["c0"],
    }
    insert([LARGE, LARGE - 1])
    assert load(**options) == [LARGE, LARGE - 1]
    with closing(sqlite3.connect(tmp_path / "source.db")) as conn, conn:
        conn.execute("UPDATE input SET id = 5 WHERE c0 = ?", [LARGE])
    load(**options)
    rows = query(tmp_path / "dest.db", "SELECT id, c0 FROM output ORDER BY id")
    assert rows == [(1, LARGE - 1), (5, LARGE)]


def test_a_history_holds_the_exact_numbers(tmp_path, insert, load):
    """One floating-point number stands for the old and the new value."""
    options = {
        "sql_backend": "sqlalchemy",
        "incremental_strategy": "scd2",
        "primary_key": ["id"],
    }
    insert([LARGE, 7])
    load(**options)
    assert load(**options) == [LARGE, 7]
    with closing(sqlite3.connect(tmp_path / "source.db")) as conn, conn:
        conn.execute("UPDATE input SET c0 = ? WHERE id = 0", [LARGE - 1])
    load(**options)
    rows = query(
        tmp_path / "dest.db",
        "SELECT id, c0, _dlt_valid_to IS NULL FROM output ORDER BY id, c0",
    )
    assert rows == [(0, LARGE - 1, 1), (0, LARGE, 0), (1, 7, 1)]


@pytest.mark.parametrize(
    "scheme, options, expected",
    [
        ("sqlite", {"incremental_strategy": "replace"}, [LARGE, 7]),
        (
            "sqlite",
            {"incremental_strategy": "merge", "primary_key": ["id"]},
            [LARGE, 7],
        ),
        ("turso", {"incremental_strategy": "replace"}, [LARGE, 7]),
        # The earlier row keeps its number, and new rows are right.
        (
            "sqlite",
            {"incremental_strategy": "append", "incremental_key": "id"},
            [1234567890123456768, 7],
        ),
        (
            "turso",
            {"incremental_strategy": "append", "incremental_key": "id"},
            [1234567890123456768, 7],
        ),
    ],
)
def test_a_table_loaded_before_goes_on(
    tmp_path, insert, load, monkeypatch, scheme, options, expected
):
    schema = "SELECT sql FROM sqlite_master WHERE name = 'output'"
    insert([LARGE, 7])
    with monkeypatch.context() as earlier:
        undo_the_fix(earlier)
        assert load(scheme, **options) == [1234567890123456768, 7]
    declared = query(tmp_path / "dest.db", schema)
    insert([LARGE - 1])
    assert load(scheme, **options) == [*expected, LARGE - 1]
    assert query(tmp_path / "dest.db", schema) == declared


@pytest.mark.parametrize("disposition", ["append", "merge"])
def test_a_nested_table_is_stored_exactly(tmp_path, disposition):
    pipeline = dlt.pipeline(
        "nested",
        destination=SqliteDestination().dlt_dest(f"sqlite:///{tmp_path}/dest.db"),
        dataset_name="main",
        pipelines_dir=str(tmp_path / "pipelines"),
    )
    items = [{"c0": Decimal(LARGE)}, {"c0": Decimal(LARGE - 1)}]
    pipeline.run(
        [{"id": Decimal(LARGE), "items": items}],
        table_name="output",
        write_disposition=disposition,
        primary_key="id",
    )
    rows = query(tmp_path / "dest.db", "SELECT c0 FROM output__items ORDER BY c0")
    assert rows == [(LARGE - 1,), (LARGE,)]


def column_type(mapper, data_type, **hints):
    """Return the type that a type mapper declares for a column."""
    return mapper.to_destination_type(
        {"name": "c0", "data_type": data_type, **hints}, {}
    )


@pytest.mark.parametrize(
    "connector, uri, exact",
    [
        (SqliteDestination, "sqlite:///shop.db", True),
        (TursoDestination, "turso:///shop.db", True),
        # Shares the factory of dlt, and its driver takes a decimal.
        (MySqlDestination, "mysql+pymysql://localhost/shop", False),
    ],
)
def test_only_sqlite_and_turso_get_the_exact_type(connector, uri, exact):
    if connector is TursoDestination:
        pytest.importorskip("turso")
    capabilities = connector().dlt_dest(uri).capabilities()
    mapper, stock = capabilities.get_type_mapper(), SqlalchemyTypeMapper(capabilities)
    dialect = sa.create_engine("sqlite://").dialect
    for data_type in ("decimal", "wei"):
        db_type = column_type(mapper, data_type)
        assert isinstance(db_type, sa.Numeric)
        assert isinstance(db_type, ExactNumeric) is exact
        for hints in ({}, {"precision": 20, "scale": 2}):
            declared = column_type(mapper, data_type, **hints).compile(dialect)
            assert declared == column_type(stock, data_type, **hints).compile(dialect)
    assert not isinstance(column_type(mapper, "double"), ExactNumeric)
    # Other engines of the process stay as they are.
    assert not isinstance(sa.Numeric().dialect_impl(dialect), ExactNumeric)
