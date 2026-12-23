"""Decimals of a DuckDB table load with all their digits."""

import duckdb
import pytest
import sqlalchemy as sa

from omniload import run_ingest
from omniload.core import router

LARGE = "1234567890123456789012345678.1234567890"

#: Values by declared type. A floating-point number holds none of the first row exactly.
VALUES = {
    "DECIMAL(16, 2)": ["99999999999999.99", "-0.10", "0.00", None],
    "DECIMAL(18, 2)": ["9999999999999999.99", "-1234567890123456.78", "1.50", None],
    "DECIMAL(20, 4)": ["1234567890123456.7891", "-0.0001", "0.0000", None],
    "DECIMAL(38, 0)": ["9007199254740993", "-" + "9" * 38, "0", None],
    "DECIMAL(38, 10)": [LARGE, f"-{LARGE}", "1.5000000000", None],
    "DECIMAL(38, 18)": ["0.100000000000000000", "-12.345678901234567891", None, None],
}


@pytest.fixture
def load(tmp_path):
    """Load a table or a query of `source.db`, and return the column `amount` as text."""

    def run(table="main.input", **options):
        run_ingest(
            source_uri=f"duckdb:///{tmp_path}/source.db",
            source_table=table,
            dest_uri=f"duckdb:///{tmp_path}/dest.db",
            dest_table="main.output",
            progress="log",
            pipelines_dir=str(tmp_path / "pipelines"),
            **options,
        )
        with duckdb.connect(f"{tmp_path}/dest.db") as conn:
            rows = conn.execute("SELECT amount::VARCHAR FROM output ORDER BY id")
            return [value for (value,) in rows.fetchall()]

    return run


@pytest.fixture
def insert(tmp_path):
    """Append to the table `input` of `source.db`, with the ids going up."""

    def run(values, sql_type="DECIMAL(38, 10)"):
        with duckdb.connect(f"{tmp_path}/source.db") as conn:
            conn.execute(
                f"CREATE TABLE IF NOT EXISTS input (id INTEGER, amount {sql_type})"
            )
            for value in values:
                conn.execute("INSERT INTO input SELECT count(*), ? FROM input", [value])

    return run


@pytest.mark.parametrize(
    "backend, level",
    [
        ("pyarrow", "minimal"),
        ("pyarrow", "full"),
        ("pyarrow", "full_with_precision"),
        ("sqlalchemy", "full"),
        ("sqlalchemy", "full_with_precision"),
    ],
)
def test_a_declared_decimal_loads_exactly(tmp_path, load, backend, level):
    names = [f"c{index}" for index in range(len(VALUES))]
    with duckdb.connect(f"{tmp_path}/source.db") as conn:
        columns = ", ".join(map(" ".join, zip(names, VALUES)))
        conn.execute(f"CREATE TABLE input (id INTEGER, amount INTEGER, {columns})")
        for index, row in enumerate(zip(*VALUES.values())):
            places = ", ".join("?" * len(row))
            conn.execute(f"INSERT INTO input VALUES ({index}, 0, {places})", row)

    load(sql_backend=backend, sql_reflection_level=level)

    with duckdb.connect(f"{tmp_path}/dest.db") as conn:
        for name, values in zip(names, VALUES.values()):
            rows = conn.execute(f"SELECT {name}::VARCHAR FROM output ORDER BY id")
            assert [value for (value,) in rows.fetchall()] == values


def test_a_decimal_read_without_its_type_is_exact_or_fails(insert, load):
    """dlt gives the column a `DECIMAL(38, 9)`."""
    options = {"sql_backend": "sqlalchemy", "sql_reflection_level": "minimal"}
    insert(["1234567890123456789.1234567890", "-0.5", "0", None])
    assert load(**options) == [
        "1234567890123456789.123456789",
        "-0.500000000",
        "0.000000000",
        None,
    ]
    insert(["1234567890123456789.1234567891"])
    with pytest.raises(Exception, match="would cause data loss"):
        load(**options)


@pytest.mark.parametrize("backend", ["pyarrow", "sqlalchemy"])
@pytest.mark.parametrize(
    "options, expected",
    [
        ({"columns": ["amount:text"]}, [LARGE, "1.5000000000", None]),
        ({"columns": ["amount:double"]}, ["1.2345678901234569e+27", "1.5", None]),
        ({"mask": ["amount:partial:3"]}, [f"123{'*' * 33}890", "1.5******000", None]),
        ({"mask": ["amount:round:1"]}, None),
    ],
)
def test_a_retyped_or_masked_decimal_starts_from_the_exact_one(
    insert, load, backend, options, expected
):
    values = [LARGE, "1.5", None]
    if expected is None:
        # The mask itself rounds with a floating-point number.
        values, expected = ["1.5", None], ["2.0000000000", None]
    insert(values)
    assert load(sql_backend=backend, **options) == expected


@pytest.mark.parametrize("backend", ["pyarrow", "sqlalchemy"])
@pytest.mark.parametrize(
    "table",
    [
        "main.input",
        "query:SELECT * FROM input",
        # The first run binds a date, which is no number.
        "query:SELECT * FROM input WHERE amount >= coalesce("
        "try_cast(CAST(:interval_start AS VARCHAR) AS DECIMAL(20, 0)), 0)",
    ],
)
def test_a_decimal_cursor_resumes_at_the_exact_number(insert, load, backend, table):
    options = {
        "sql_backend": backend,
        "incremental_key": "amount",
        "incremental_strategy": "append",
    }
    # One floating-point number stands for all of these.
    first = ["1234567890123456900", "1234567890123456901"]
    second = ["1234567890123456902", "1234567890123456950"]
    insert(first, "DECIMAL(20, 0)")
    assert [value.split(".")[0] for value in load(table, **options)] == first
    insert(second)
    assert [value.split(".")[0] for value in load(table, **options)] == first + second


@pytest.mark.parametrize("backend", ["pyarrow", "sqlalchemy"])
def test_a_number_that_was_right_before_does_not_repeat_its_row(
    insert, load, monkeypatch, backend
):
    """dlt tells the newest rows apart by their text, stored by the earlier load."""
    options = {
        "sql_backend": backend,
        "incremental_key": "id",
        "incremental_strategy": "append",
    }
    insert(["1.5", "0"])
    with monkeypatch.context() as earlier:
        earlier.setattr(router, "_duckdb_engine_adapter", lambda engine: engine)
        load(**options)
    insert(["-0.0000001200"])
    assert load(**options) == ["1.5000000000", "0.0000000000", "-0.0000001200"]


def test_a_full_refresh_repairs_a_table_loaded_before(insert, load, monkeypatch):
    options = {"incremental_key": "amount", "incremental_strategy": "append"}
    first, second = ["1234567890123456900"], ["1234567890123456901"]
    insert(first, "DECIMAL(20, 0)")
    with monkeypatch.context() as earlier:
        earlier.setattr(router, "_duckdb_engine_adapter", lambda engine: engine)
        # Also the stored cursor, which the next row does not reach.
        assert load(**options) == ["1234567890123457024"]
    insert(second)
    assert load(**options, full_refresh=True) == first + second


def test_a_query_loads_exactly(insert, load):
    insert(["1234567890123456789.123456789"], "DECIMAL(38, 9)")
    assert load("query:SELECT * FROM input") == ["1234567890123456789.123456789"]


def test_a_text_that_does_not_fit_a_decimal_still_fails_the_read(insert, load):
    insert(["1.5", "9" * 34], "VARCHAR")
    with pytest.raises(Exception, match="Column 'amount' holds a number with 34 digit"):
        load(sql_backend="pyarrow", columns=["amount:decimal"])


@pytest.mark.parametrize(
    "uri, exact",
    [
        ("duckdb:///warehouse.duckdb", True),
        ("md://analytics?token=secret", True),
        ("motherduck://analytics?token=secret", True),
        # These hold no `Decimal`, so SQLAlchemy has to make one.
        ("sqlite:///shop.db", None),
        ("postgresql://localhost/shop", None),
    ],
)
def test_the_dialect_of_duckdb_is_told_of_its_decimals(uri, exact):
    built = {}
    source = router.SqlSourceRouter(
        table_builder=lambda **kwargs: built.update(kwargs) or sa
    )
    source.dlt_source(uri, "main.input")
    adapter = built["engine_adapter_callback"]
    if exact is None:
        assert adapter is None
        return
    engine = sa.create_engine("duckdb:///:memory:")
    assert adapter(engine) is engine
    assert engine.dialect.supports_native_decimal is True
