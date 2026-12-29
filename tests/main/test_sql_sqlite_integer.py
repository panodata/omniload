"""Integers in a decimal column of SQLite load with all their digits."""

import sqlite3
from contextlib import closing
from decimal import Decimal

import duckdb
import pytest
import sqlalchemy as sa

from omniload import run_ingest
from omniload.core import router
from omniload.source.sql_database.sqlite import ExactNumeric

LARGE = 1234567890123456789

SQL_TYPES = [
    "DECIMAL(19, 0)",
    "DECIMAL(38, 2)",
    "NUMERIC(38, 10)",
    "DECIMAL",
    "NUMERIC",
    "MONEY",
]

#: Values that SQLite stores as integers. A floating-point number holds only the last one.
INTEGERS = [LARGE, -LARGE, 2**53 + 1, 2**63 - 1, 0]


@pytest.fixture
def load(tmp_path):
    """Load a table or a query of `source.db`, and return the columns after `id` as text."""

    def run(table="main.input", scheme="sqlite", **options):
        run_ingest(
            source_uri=f"{scheme}:///{tmp_path}/source.db",
            source_table=table,
            dest_uri=f"duckdb:///{tmp_path}/dest.db",
            dest_table="main.output",
            progress="log",
            pipelines_dir=str(tmp_path / "pipelines"),
            **options,
        )
        with duckdb.connect(f"{tmp_path}/dest.db") as conn:
            rows = conn.execute(
                "SELECT COLUMNS('^c')::VARCHAR FROM output ORDER BY id"
            ).fetchall()
        return [row[0] if len(row) == 1 else row for row in rows]

    return run


@pytest.fixture
def insert(tmp_path):
    """Append to the table `input` of `source.db`, with the ids going up."""

    def run(values, *sql_types):
        sql_types = sql_types or ("DECIMAL(38, 2)",)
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
    """Leave the engine as it is, as an earlier release did."""
    patch.setattr(router, "_sqlite_engine_adapter", lambda engine: engine)


both_backends = pytest.mark.parametrize("backend", ["pyarrow", "sqlalchemy"])


@pytest.mark.parametrize(
    "scheme, backend, level",
    [
        ("sqlite", "pyarrow", "minimal"),
        ("sqlite", "pyarrow", "full"),
        ("sqlite", "pyarrow", "full_with_precision"),
        ("sqlite", "sqlalchemy", "minimal"),
        ("sqlite", "sqlalchemy", "full"),
        ("sqlite", "sqlalchemy", "full_with_precision"),
        ("sqlite+turso", "pyarrow", "full"),
        ("sqlite+turso", "sqlalchemy", "full"),
    ],
)
def test_an_integer_in_a_decimal_column_loads_exactly(
    insert, load, scheme, backend, level
):
    if scheme == "sqlite+turso":
        pytest.importorskip("turso")
    insert([*INTEGERS, None], *SQL_TYPES)

    rows = load(scheme=scheme, sql_backend=backend, sql_reflection_level=level)

    assert rows.pop() == (None,) * len(SQL_TYPES)
    for row, integer in zip(rows, INTEGERS):
        assert [Decimal(value) for value in row] == [integer] * len(SQL_TYPES)


@both_backends
@pytest.mark.parametrize("level", ["minimal", "full", "full_with_precision"])
def test_any_other_number_loads_as_before(insert, load, monkeypatch, backend, level):
    options = {
        "sql_backend": backend,
        "sql_reflection_level": level,
        "incremental_strategy": "replace",
    }
    # SQLite stores the number in a text, and 9.5e18 as a floating-point one.
    numbers = [2**53, -(2**53), 42, 0, "7", 0.1, -1.25, "2.5", 9.5e18, None]
    insert(numbers, *SQL_TYPES, "DOUBLE")
    with monkeypatch.context() as earlier:
        undo_the_fix(earlier)
        expected = load(**options)
    assert len(expected) == 10
    assert load(**options) == expected


@both_backends
@pytest.mark.parametrize("value", ["a word", b"12"])
def test_a_value_that_is_no_number_still_fails(insert, load, backend, value):
    insert([value])
    with pytest.raises(Exception, match="real number"):
        load(sql_backend=backend)


@both_backends
@pytest.mark.parametrize(
    "sql_type, options, expected",
    [
        (
            "DECIMAL(38, 2)",
            {"columns": ["c0:text"]},
            [f"{LARGE}.00", "7.00", "1.50", None],
        ),
        (
            "DECIMAL(38, 2)",
            {"columns": ["c0:double"]},
            ["1.2345678901234568e+18", "7.0", "1.5", None],
        ),
        (
            "DECIMAL(19, 0)",
            {"mask": ["c0:partial:3"]},
            [f"123{'*' * 13}789", "*", "*", None],
        ),
    ],
)
def test_a_retyped_or_masked_integer_starts_from_the_exact_one(
    insert, load, backend, sql_type, options, expected
):
    insert([LARGE, 7, 1.5, None], sql_type)
    assert load(sql_backend=backend, **options) == expected


@both_backends
def test_two_large_keys_stay_two_rows(insert, load, backend):
    """One floating-point number stands for both."""
    insert([LARGE, LARGE - 1], "DECIMAL(19, 0)")
    options = {"incremental_strategy": "merge", "primary_key": ["c0"]}
    assert load(sql_backend=backend, **options) == [str(LARGE), str(LARGE - 1)]


@both_backends
@pytest.mark.parametrize(
    "scheme, table",
    [
        ("sqlite", "main.input"),
        ("sqlite+turso", "main.input"),
        # A query has no decimal column, and was exact before.
        ("sqlite", "query:SELECT * FROM input"),
        (
            "sqlite",
            "query:SELECT * FROM input WHERE c0 >= CASE typeof(:interval_start) "
            "WHEN 'text' THEN 0 ELSE :interval_start END",
        ),
    ],
)
@pytest.mark.parametrize(
    "first, second",
    [
        # One floating-point number, larger than all but the last, stands for these four.
        (
            ["1234567890123456900", "1234567890123456901"],
            ["1234567890123456902", "1234567890123456950"],
        ),
        (["1.5", "2.25"], ["2.75", "3"]),
    ],
)
def test_a_cursor_resumes_at_the_exact_number(
    insert, load, backend, scheme, table, first, second
):
    if scheme == "sqlite+turso":
        pytest.importorskip("turso")
    options = {
        "scheme": scheme,
        "sql_backend": backend,
        "incremental_key": "c0",
        "incremental_strategy": "append",
    }

    def numbers():
        return [Decimal(value) for value in load(table, **options)]

    insert(first)
    assert numbers() == [Decimal(value) for value in first]
    insert(second)
    assert numbers() == [Decimal(value) for value in first + second]


@both_backends
def test_a_number_that_was_right_before_does_not_repeat_its_row(
    insert, load, monkeypatch, backend
):
    """dlt tells the newest rows apart by their text, stored by the earlier load."""
    options = {
        "sql_backend": backend,
        "incremental_key": "id",
        "incremental_strategy": "append",
    }
    insert([1.5, 7])
    with monkeypatch.context() as earlier:
        undo_the_fix(earlier)
        load(**options)
    insert([8])
    assert load(**options) == ["1.50", "7.00", "8.00"]


def test_a_full_refresh_repairs_a_table_loaded_before(insert, load, monkeypatch):
    options = {"incremental_key": "c0", "incremental_strategy": "append"}
    first, second = "1234567890123456900", "1234567890123456901"
    insert([first], "DECIMAL(19, 0)")
    with monkeypatch.context() as earlier:
        undo_the_fix(earlier)
        # Also the stored cursor, which the next row does not reach.
        assert load(**options) == ["1234567890123457024"]
    insert([second])
    assert load(**options, full_refresh=True) == [first, second]


@pytest.mark.parametrize(
    "value, bound",
    [
        (Decimal(2**53 + 1), 2**53 + 1),
        (Decimal(-LARGE), -LARGE),
        (Decimal(f"{LARGE}.00"), LARGE),
        (LARGE, LARGE),
        # As SQLAlchemy binds them. A query can divide by such a value.
        (Decimal(7), 7.0),
        (7, 7.0),
        (Decimal("0.1"), 0.1),
        # More digits than a floating-point number has, but no integer.
        (Decimal("9007199254740993.5"), 9007199254740994.0),
        # SQLite has no such integer.
        (Decimal(2**63 + 1), 2.0**63),
        (Decimal("1E+400"), float("inf")),
        (Decimal("-Infinity"), float("-inf")),
        (Decimal("NaN"), float("nan")),
        (True, 1.0),
        (None, None),
    ],
)
def test_a_bound_number_is_an_integer_only_if_it_has_to_be(value, bound):
    process = ExactNumeric().bind_processor(sa.create_engine("sqlite://").dialect)
    # As text, which tells `7` from `7.0`, and finds `nan` equal.
    assert repr(process(value)) == repr(bound)


@pytest.mark.parametrize("value", [True, False, 5, 0.1, float("nan"), None])
def test_a_small_number_is_read_as_sqlalchemy_reads_it(value):
    """With the same decimals, which `scd2` and an incremental load compare.

    No driver returns a boolean today.
    """
    dialect = sa.create_engine("sqlite://").dialect
    ours, theirs = (
        sql_type(38, 2).result_processor(dialect, None)
        for sql_type in (ExactNumeric, sa.Numeric)
    )
    assert repr(ours(value)) == repr(theirs(value))


@pytest.mark.parametrize(
    "uri, exact",
    [
        ("sqlite:///shop.db", True),
        ("sqlite+turso:///shop.db", True),
        # Their drivers return a decimal.
        ("postgresql://localhost/shop", False),
        ("mysql://localhost/shop", False),
    ],
)
def test_only_the_dialect_of_sqlite_gets_the_exact_type(uri, exact):
    built = {}
    source = router.SqlSourceRouter(
        table_builder=lambda **kwargs: built.update(kwargs) or sa
    )
    source.dlt_source(uri, "main.input")
    adapter = built["engine_adapter_callback"]
    if not exact:
        assert adapter is None
        return
    engine, other = sa.create_engine("sqlite://"), sa.create_engine("sqlite://")
    assert adapter(engine) is engine
    for sql_type in (sa.Numeric(), sa.DECIMAL(19, 0)):
        assert isinstance(sql_type.dialect_impl(engine.dialect), ExactNumeric)
        assert not isinstance(sql_type.dialect_impl(other.dialect), ExactNumeric)
    for sql_type in (sa.Float(), sa.REAL(), sa.Double()):
        assert not isinstance(sql_type.dialect_impl(engine.dialect), ExactNumeric)
