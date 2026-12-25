"""Numbers loaded as decimals are exact, or fail the read."""

import re
import sqlite3
import time
from decimal import Decimal
from enum import Enum
from typing import Any
from uuid import uuid4

import dlt
import duckdb
import pyarrow as pa
import pytest
from dlt.common.configuration.container import Container
from dlt.common.destination import DestinationCapabilitiesContext
from dlt.pipeline.exceptions import PipelineStepFailed
from dlt.sources.sql_database.helpers import get_table_loader_class

from omniload.source.sql_database.loader import (
    DecimalColumn,
    ExactDecimalRows,
    loader_class,
)
from tests.util import invoke_ingest_command

QUERY = "query:SELECT id, amount FROM input"


@pytest.fixture
def load(tmp_path):
    """Load texts from a SQLite column into a decimal column in DuckDB."""

    def run(values, table="main.input", sql_type="TEXT", **options):
        with sqlite3.connect(tmp_path / "source.db") as conn:
            conn.execute("DROP TABLE IF EXISTS input")
            conn.execute(f"CREATE TABLE input (id INTEGER, amount {sql_type})")
            conn.executemany("INSERT INTO input VALUES (?, ?)", enumerate(values))
        conn.close()
        options = {"sql_backend": "pyarrow", "columns": "amount:decimal", **options}
        return invoke_ingest_command(
            f"sqlite:///{tmp_path}/source.db",
            table,
            f"duckdb:///{tmp_path}/dest.db",
            "main.output",
            print_output=False,
            **options,
        )

    return run


@pytest.fixture
def loaded(tmp_path):
    """Read the numbers back from DuckDB."""

    def run(order="id"):
        with duckdb.connect(f"{tmp_path}/dest.db") as conn:
            rows = conn.execute(
                f"SELECT amount::VARCHAR FROM output ORDER BY {order}"
            ).fetchall()
        return [value for (value,) in rows]

    return run


# How the rows are read: as Arrow tables, or as rows that dlt hands to Arrow later.
each_way = pytest.mark.parametrize(
    "options",
    [
        {"sql_backend": "pyarrow"},
        {"sql_backend": "sqlalchemy"},
        {"table": QUERY},
    ],
    ids=["pyarrow", "sqlalchemy", "query"],
)


# Arrow turns each of these into another number, if it is not kept from it.
@pytest.mark.parametrize(
    "value, digits",
    [
        ("6722340452780759740568693517716367", "34 digits"),
        ("-6722340452780759740568693517716367", "34 digits"),
        ("1.5e34", "35 digits"),
        ("805976875277782991122449724805941876202603674", "45 digits"),
        ("55309848196823748152541994920.7209673502", "29 digits"),
        ("9.825905988946105594442533227903845117104764108718", "1 digits"),
        (f"0.{'0' * 47}5", "0 digits"),
        ("1e-100000000", "0 digits"),
    ],
)
@each_way
def test_a_text_that_does_not_fit_a_decimal_fails_the_read(
    load, value, digits, options
):
    result = load(["1.5", None, value], **options)
    assert result.exit_code != 0
    assert f"Column 'amount' holds a number with {digits}" in str(result.exception)


@each_way
def test_texts_that_fit_a_decimal_load_exactly(load, loaded, options):
    largest = "99999999999999999999999999999.999999999"
    values = [largest, f"-{largest}", "0.5", f"1.5{'0' * 60}", "0.0", None]
    result = load(values, **options)
    assert result.exit_code == 0, result.exception
    assert loaded() == [
        largest,
        f"-{largest}",
        "0.500000000",
        "1.500000000",
        "0.000000000",
        None,
    ]


@pytest.mark.parametrize(
    "value",
    [
        "n/a",
        "NaN",
        f"1e{'9' * 30}",
        "1_000",
        f"1_000.{'0' * 40}",
        f" 1.{'0' * 40}",
        "\u0661" * 40,
    ],
)
def test_a_text_that_is_no_number_fails_the_conversion(load, value):
    result = load(["1.5", value])
    assert result.exit_code != 0
    assert "holds a number" not in str(result.exception)


def test_a_text_with_a_decimal_too_many_fails_the_read(load):
    """Arrow notices this one itself."""
    result = load(["1.5", "1.1234567891"])
    assert result.exit_code != 0
    assert "would cause data loss" in str(result.exception)


def test_the_loader_builds_on_the_one_dlt_has_for_the_backend():
    assert issubclass(loader_class("pyarrow"), get_table_loader_class("pyarrow"))


@pytest.mark.parametrize(
    "value", [None, Decimal(0), Decimal("0E-76"), Decimal("0.5"), "0", "0.5", "n/a", 0]
)
def test_a_type_without_whole_digits_takes_a_fraction(value):
    """dlt gives a `NUMERIC(77, 77)` this type."""
    column = DecimalColumn(0, "ratio", pa.decimal256(76, 76))
    assert not column.fits([(value,)])
    fitted = column.fit(value)
    assert type(fitted) is type(value)
    assert fitted == value or Decimal(fitted) == Decimal(value)


def test_only_a_number_that_does_not_fit_is_looked_at_again():
    column = DecimalColumn(0, "amount", pa.decimal128(38, 9))
    assert column.fits(
        [(None,), (Decimal(0),), (Decimal("9" * 29),), (Decimal("-0.5"),)]
    )
    assert not column.fits([(Decimal("1E+29"),)])
    assert not column.fits([(Decimal(f"1.{'0' * 38}"),)])
    assert not column.fits([(Decimal("5E-48"),)])
    assert column.fit(Decimal("Infinity")).is_infinite()
    out_of_range = f"1e{'9' * 30}"
    assert column.fit(out_of_range) == out_of_range


def test_a_long_text_that_is_no_number_is_told_apart_at_once():
    """A pattern that tries each way to split the digits takes many seconds here."""
    column = DecimalColumn(0, "amount", pa.decimal128(38, 9))
    text = f"{'1' * 40_000}x"
    start = time.process_time()
    assert column.fit(text) == text
    assert time.process_time() - start < 1


def test_a_number_with_few_digits_loses_its_extra_zeros_as_well():
    """With 48 decimals, Arrow would read past its powers of ten."""
    column = DecimalColumn(0, "amount", pa.decimal128(38, 18))
    fitted = column.fit(Decimal(f"0.{'0' * 17}1{'0' * 30}"))
    assert fitted == Decimal("1E-18")
    assert fitted.as_tuple().exponent == -18


LONG = "55309848196823748152541994920.7209673502"


@pytest.mark.parametrize("value", [f"1_000.{'0' * 40}", f" 1000.{'0' * 40}\n"])
def test_a_text_that_only_python_reads_as_a_number_is_checked_as_well(
    load, loaded, value
):
    """dlt makes a decimal of it with Python, before Arrow gets it."""
    result = load([value], sql_backend="sqlalchemy")
    assert result.exit_code == 0, result.exception
    assert loaded() == ["1000.000000000"]
    result = load([f"5_{LONG[1:]}"], sql_backend="sqlalchemy")
    assert "holds a number with 29 digits" in str(result.exception)


def test_a_hexadecimal_text_is_checked_as_well(load, loaded):
    """dlt reads one that starts with `0x`, and puts any other into a column of its own."""
    result = load(["0x10", " 0xFF ", "0X10", "-0x10"], sql_backend="sqlalchemy")
    assert result.exit_code == 0, result.exception
    assert loaded() == ["16.000000000", "255.000000000", None, None]
    result = load([f"0x{'f' * 32}"], sql_backend="sqlalchemy")
    assert "holds a number with 39 digits" in str(result.exception)


@pytest.mark.parametrize("table", ["main.input", QUERY])
@pytest.mark.parametrize("value", [5e-48, -1e-48])
def test_a_float_that_does_not_fit_a_decimal_fails_the_read(load, loaded, table, value):
    """dlt makes a decimal of its shortest text, which Arrow would load as 0."""
    rows = {"table": table, "sql_type": "REAL", "sql_backend": "sqlalchemy"}
    result = load([0.5, value], **rows)
    assert "0 digits before the decimal point and 48 after" in str(result.exception)
    result = load([value], **rows, columns="amount:text")
    assert result.exit_code == 0, result.exception
    assert loaded() == [str(value)]


def test_floats_that_fit_a_decimal_load_as_before(load, loaded):
    """dlt writes infinity as null."""
    values = [0.1, -0.0, 5e-9, 1e22, 123456789012345.67, float("inf"), None]
    result = load(values, sql_type="REAL", sql_backend="sqlalchemy")
    assert result.exit_code == 0, result.exception
    assert loaded() == [
        "0.100000000",
        "0.000000000",
        "0.000000005",
        "10000000000000000000000.000000000",
        "123456789012345.670000000",
        None,
        None,
    ]


def test_a_float_with_a_few_decimals_too_many_still_fails_in_arrow(load):
    result = load([0.1 + 0.2], sql_type="REAL", sql_backend="sqlalchemy")
    assert "would cause data loss" in str(result.exception)


def test_a_float_that_is_no_number_stays_null_without_whole_digits(load_rows, loaded):
    """Each number is looked at more closely in a column of this type."""
    hint = {"data_type": "decimal", "precision": 5, "scale": 5}
    values = [0.5, float("inf"), float("nan")]
    rows = [{"id": id, "amount": value} for id, value in enumerate(values)]
    load_rows([rows], columns={"amount": hint})
    number, *others = loaded()
    assert Decimal(number) == Decimal("0.5")
    assert others == [None, None]


@pytest.mark.parametrize(
    "first, long",
    [("n/a", LONG), (5e-48, str(float(LONG))), (True, "true"), (uuid4(), LONG)],
)
def test_the_first_value_makes_the_type_of_a_column(load_rows, loaded, first, long):
    """dlt converts the decimals that follow to one of these types."""
    values = [first, Decimal(LONG)]
    load_rows([[{"id": id, "amount": value} for id, value in enumerate(values)]])
    assert loaded() == [str(first).lower(), long]


@pytest.mark.parametrize(
    "hint",
    [{"data_type": "decimal", "precision": 38, "scale": 1}, {"data_type": "text"}],
)
def test_a_column_of_its_own_can_have_another_type(load_rows, tmp_path, hint):
    """The number fits this type, and not the `DECIMAL(38, 9)` that dlt chooses."""
    number = Decimal("6722340452780759740568693517716367.5")
    columns = {
        "Total Amount": {"data_type": "bigint"},
        "Total Amount__v_decimal": hint,
    }
    load_rows([[{"Total Amount": number}]], columns=columns)
    with duckdb.connect(f"{tmp_path}/dest.db") as conn:
        rows = conn.execute("SELECT total_amount__v_decimal::VARCHAR FROM output")
        assert rows.fetchall() == [(str(number),)]


@pytest.mark.parametrize("value", ["5e-48", 5e-48])
def test_only_the_decimals_next_to_integers_are_checked(load_rows, value):
    """dlt puts the other values into columns of their own as well."""
    load_rows(
        [[{"amount": 1}, {"amount": value}, {"amount": Decimal(f"1.5{'0' * 60}")}]]
    )


def test_a_text_that_dlt_reads_as_a_time_makes_no_column_of_texts(load_rows):
    """dlt puts the decimal into a column of its own."""
    rows = [{"amount": "2026-12-24T00:00:00Z"}, {"amount": Decimal(LONG)}]
    with pytest.raises(PipelineStepFailed, match="Column 'amount' holds a number"):
        load_rows([rows])


@pytest.mark.parametrize("columns", [None, {"amount": {"data_type": "bigint"}}])
def test_a_decimal_that_gets_a_column_of_its_own_is_checked(
    load_rows, tmp_path, columns
):
    """dlt puts it next to a column of integers, here one from an earlier run."""
    load_rows([[{"id": 1, "amount": 1}]], columns=columns)
    load_rows([[{"id": 2, "amount": Decimal(f"1.5{'0' * 60}")}]], columns=columns)
    with pytest.raises(PipelineStepFailed, match="Column 'amount' holds a number"):
        load_rows([[{"id": 3, "amount": Decimal(LONG)}]], columns=columns)
    with duckdb.connect(f"{tmp_path}/dest.db") as conn:
        rows = conn.execute("SELECT amount, amount__v_decimal FROM output ORDER BY id")
        assert rows.fetchall() == [(1, None), (None, Decimal("1.5"))]


@pytest.mark.parametrize("pages", [1, 2])
def test_a_decimal_makes_a_column_of_decimals(load_rows, loaded, pages):
    """dlt then makes decimals of the texts and floats as well, also on later pages."""

    def split(*values):
        rows = [{"id": id, "amount": value} for id, value in enumerate(values)]
        return [rows] if pages == 1 else [rows[:2], rows[2:]]

    load_rows(split(None, Decimal("1.5"), f"2.5{'0' * 60}", 0.5))
    assert loaded() == [None, "1.500000000", "2.500000000", "0.500000000"]


@pytest.mark.parametrize("value", ["5e-48", 5e-48])
@pytest.mark.parametrize("pages", [1, 2])
@pytest.mark.parametrize("null", [None, float("inf"), float("nan")])
def test_a_value_that_does_not_fit_a_column_of_decimals_fails(
    load_rows, value, pages, null
):
    """The first value is one that dlt writes as null."""
    rows = [{"amount": null}, {"amount": Decimal("1.5")}, {"amount": value}]
    with pytest.raises(PipelineStepFailed, match="Column 'amount' holds a number"):
        load_rows([rows] if pages == 1 else [rows[:1], rows[1:]])


def test_an_enum_is_checked_by_its_value(load_rows, loaded):
    """A function that reshapes the rows can return one."""
    number = Enum("number", {"HALF": "0.5", "TINY": "5e-48"})
    columns = {"amount": {"data_type": "decimal"}}
    load_rows([[{"id": 1, "amount": number.HALF}]], columns=columns)
    assert loaded() == ["0.500000000"]
    with pytest.raises(PipelineStepFailed, match="Column 'amount' holds a number"):
        load_rows([[{"id": 2, "amount": number.TINY}]], columns=columns)


def test_an_enum_makes_the_type_of_a_column_by_its_value(load_rows):
    number = Enum("number", {"HALF": Decimal("0.5")})
    with pytest.raises(PipelineStepFailed, match="Column 'amount' holds a number"):
        load_rows([[{"amount": number.HALF}, {"amount": "5e-48"}]])


@pytest.mark.parametrize("odd, tries", [("n/a", 0), (f"1.5{'0' * 60}", 2)])
def test_one_odd_value_does_not_slow_down_the_others(
    load, loaded, monkeypatch, odd, tries
):
    """A conversion by Arrow for each number of the page takes seconds."""
    tried = []
    loads_exactly = DecimalColumn.loads_exactly

    def count(self, values):
        tried.append(values)
        return loads_exactly(self, values)

    monkeypatch.setattr(DecimalColumn, "loads_exactly", count)
    result = load(["0.5"] * 100 + [odd], sql_backend="sqlalchemy")
    assert result.exit_code == 0, result.exception
    assert loaded()[:100] == ["0.500000000"] * 100
    assert len(tried) == tries


@pytest.mark.parametrize("table", ["main.input", QUERY])
def test_the_message_names_a_way_to_load_the_rows(load, loaded, table):
    result = load([LONG], table=table, sql_backend="sqlalchemy")
    assert "--sql-backend sqlalchemy --columns amount:text" in str(result.exception)
    result = load([LONG], table=table, sql_backend="sqlalchemy", columns="amount:text")
    assert result.exit_code == 0, result.exception
    assert loaded() == [LONG]


def test_the_type_in_the_destination_decides_for_a_query(load, loaded):
    """A query declares no types, so dlt loads its numbers as the table has them."""
    rows = {"sql_backend": "sqlalchemy", "columns": None}
    result = load(["1.5"], sql_type="NUMERIC(38, 2)", **rows)
    assert result.exit_code == 0, result.exception
    append = {"table": QUERY, "inc_strategy": "append", **rows}
    # Too large for a `DECIMAL(38, 9)`, which the column would have without the table.
    large = f"{'9' * 36}.25"
    result = load([large, f"{'9' * 36}.5{'0' * 40}"], **append)
    assert result.exit_code == 0, result.exception
    assert loaded("amount") == ["1.50", large, f"{'9' * 36}.50"]
    result = load([f"{'9' * 37}.25"], **append)
    assert "holds a number with 37 digits" in str(result.exception)


def test_a_number_that_fits_is_no_change_to_scd2(load, loaded):
    """It compares the rows as written, so `2.5` must not become `2.500000000`."""
    scd2 = {"sql_backend": "sqlalchemy", "inc_strategy": "scd2"}
    assert load(["2.5"], **scd2).exit_code == 0
    # Here, the second number has its zeros cut.
    result = load(["2.5", f"1.5{'0' * 60}"], **scd2)
    assert result.exit_code == 0, result.exception
    assert loaded() == ["2.500000000", "1.500000000"]


@pytest.mark.parametrize(
    "sql_type, value", [("NUMERIC(5, 5)", "0.5"), ("NUMERIC(10, 2)", f"0.5{'0' * 19}")]
)
def test_a_number_that_arrow_loads_is_no_change_to_scd2(
    load_rows, loaded, sql_type, value
):
    """Neither fits by its digits, and Arrow loads both exactly."""
    precision, scale = map(int, re.findall(r"\d+", sql_type))
    hint = {"data_type": "decimal", "precision": precision, "scale": scale}
    seen = []
    load_rows([[{"id": 1, "amount": Decimal(value)}]], seen, columns={"amount": hint})
    assert str(seen[0]["amount"]) == value
    assert Decimal(loaded()[0]) == Decimal(value)


@pytest.mark.parametrize("table", ["main.input", QUERY])
def test_the_step_sees_the_masked_number(load, loaded, table):
    result = load([LONG], table=table, sql_backend="sqlalchemy", mask="amount:fixed:12")
    assert result.exit_code == 0, result.exception
    assert loaded() == ["12.000000000"]


def test_digits_in_a_text_without_a_type_are_no_number(load, loaded):
    digits = "9" * 40
    result = load([digits], table=QUERY, columns=None)
    assert result.exit_code == 0, result.exception
    assert loaded() == [digits]


def test_a_text_that_is_no_number_goes_to_dlt(load, loaded):
    """dlt puts it into a column of its own."""
    result = load(["1.5", "n/a", f"2.5{'0' * 60}"], sql_backend="sqlalchemy")
    assert result.exit_code == 0, result.exception
    assert loaded() == ["1.500000000", None, "2.500000000"]


def test_another_file_format_loads_as_before(load, loaded):
    """DuckDB rounds the number itself, from a file that has all its digits."""
    result = load([LONG], sql_backend="sqlalchemy", loader_file_format="jsonl")
    assert result.exit_code == 0, result.exception
    assert loaded() == ["55309848196823748152541994920.720967350"]


@pytest.fixture
def load_rows(tmp_path):
    """Load rows through the step into DuckDB, as Parquet."""
    pipeline = dlt.pipeline(
        "decimals",
        destination=dlt.destinations.duckdb(f"{tmp_path}/dest.db"),
        dataset_name="main",
        pipelines_dir=str(tmp_path / "pipelines"),
    )

    def run(pages, seen=None, schema: Any = None, **hints):
        resource = dlt.resource(iter(pages), name="output", **hints)
        resource.add_step(ExactDecimalRows())
        if seen is not None:
            resource.add_metrics(lambda rows, meta, metrics: seen.extend(rows))
        pipeline.run(resource, schema=schema, loader_file_format="parquet")

    return run


@pytest.mark.parametrize(
    "value", [Decimal(LONG), Decimal(f"-{LONG}"), Decimal("5E-48")]
)
def test_a_decimal_without_a_type_is_checked(load_rows, value):
    """Its column has a type once dlt has seen the number."""
    pages = [
        [],
        [{"id": 1, "Total Amount": None}],
        [{"id": 2, "Total Amount": Decimal("1.5")}, {"id": 3, "Total Amount": value}],
    ]
    with pytest.raises(
        PipelineStepFailed, match="Column 'Total Amount' holds a number"
    ):
        load_rows(pages)


def test_a_single_row_is_checked(load_rows):
    with pytest.raises(PipelineStepFailed, match="Column 'amount' holds a number"):
        load_rows([{"id": 1, "amount": Decimal(LONG)}])


def test_decimals_that_fit_load_exactly(load_rows, loaded):
    values = [Decimal("-0.5"), None, Decimal(0), Decimal(f"1.5{'0' * 60}")]
    load_rows([[{"id": id, "amount": value} for id, value in enumerate(values)], []])
    assert loaded() == ["-0.500000000", None, "0.000000000", "1.500000000"]


@pytest.mark.parametrize("name", ["amount", "Total Amount", "a__b", "a___B c", "x_"])
def test_the_type_of_a_column_is_found_by_any_name(load_rows, tmp_path, name):
    """The number fits the type, and not the `DECIMAL(38, 9)` of a column without one."""
    number = Decimal("6722340452780759740568693517716367")
    columns = {name: {"data_type": "decimal", "precision": 38, "scale": 0}}
    load_rows([[{name: number}]], columns=columns)
    with duckdb.connect(f"{tmp_path}/dest.db") as conn:
        assert conn.execute("SELECT * FROM output").fetchall()[0][0] == number


def test_the_type_of_a_column_is_found_in_an_old_schema(load_rows, tmp_path):
    """One that dlt stored before it kept the two underscores."""
    number = Decimal("6722340452780759740568693517716367")
    schema = dlt.Schema("decimals")
    schema._normalizers_config["use_break_path_on_normalize"] = False
    columns = {"a_b": {"data_type": "decimal", "precision": 38, "scale": 0}}
    load_rows([[{"a__b": number}]], schema=schema, columns=columns)
    with duckdb.connect(f"{tmp_path}/dest.db") as conn:
        assert conn.execute("SELECT a_b FROM output").fetchall() == [(number,)]


def test_a_row_outside_the_interval_is_not_checked(load_rows, loaded):
    """dlt drops the rows of a query that the incremental key leaves out."""
    values = [Decimal(LONG), Decimal("2.5"), Decimal(LONG)]
    interval = dlt.sources.incremental("id", initial_value=1, end_value=2)
    rows = [{"id": id, "amount": value} for id, value in enumerate(values)]
    load_rows([rows], incremental=interval)
    assert loaded() == ["2.500000000"]


@pytest.mark.parametrize("value", ["NaN", "Infinity", "-Infinity"])
def test_a_decimal_that_is_no_number_fails_in_arrow(load_rows, value):
    with pytest.raises(PipelineStepFailed, match=f"'{value}' is not a valid decimal"):
        load_rows([[{"id": 1, "amount": Decimal(value)}]])


@pytest.mark.parametrize(
    "data_type, loaded_value", [("text", LONG), ("double", str(float(LONG)))]
)
def test_a_decimal_that_loads_as_another_type_is_not_checked(
    load_rows, loaded, data_type, loaded_value
):
    columns = {"amount": {"data_type": data_type}}
    load_rows([[{"id": 1, "amount": Decimal(LONG)}]], columns=columns)
    assert loaded() == [loaded_value]
    # The type stays when a later run does not name it.
    load_rows([[{"id": 2, "amount": Decimal(LONG)}]])
    assert loaded() == [loaded_value] * 2


@pytest.mark.parametrize("value", ["{'amount': n}", "[{'amount': n}]"])
@pytest.mark.parametrize("table", ["main.input", "query:SELECT * FROM main.input"])
def test_a_nested_decimal_keeps_its_digits_as_json(tmp_path, table, value):
    """The step does not look into nested values, as SQL sources do not flatten them."""
    number = "123456789012345678901234567890123.12345"
    with duckdb.connect(f"{tmp_path}/source.db") as conn:
        conn.execute(
            f"CREATE TABLE input AS SELECT 1 AS id, {value} AS payload "
            f"FROM (SELECT '{number}'::DECIMAL(38, 5) AS n)"
        )
    result = invoke_ingest_command(
        f"duckdb:///{tmp_path}/source.db",
        table,
        f"duckdb:///{tmp_path}/dest.db",
        "main.output",
        sql_backend="sqlalchemy",
        print_output=False,
    )
    assert result.exit_code == 0
    with duckdb.connect(f"{tmp_path}/dest.db") as conn:
        [(payload,)] = conn.execute("SELECT payload::VARCHAR FROM output").fetchall()
    assert f'"amount":"{number}"' in payload


@pytest.mark.parametrize(
    "requested, preferred, supported, expected",
    [
        ("parquet", "jsonl", ["jsonl", "parquet"], True),
        (None, "parquet", ["jsonl", "parquet"], True),
        ("preferred", "parquet", ["jsonl", "parquet"], True),
        ("jsonl", "parquet", ["jsonl", "parquet"], False),
        (None, "jsonl", ["jsonl", "parquet"], False),
        # dlt falls back where a driver for Parquet is missing.
        ("parquet", "jsonl", ["jsonl"], False),
    ],
)
def test_the_step_knows_the_file_format(requested, preferred, supported, expected):
    """The selector stands for the one of a destination, such as PostgreSQL's."""
    caps = DestinationCapabilitiesContext.generic_capabilities("insert_values")
    caps.loader_file_format_selector = lambda *_, **__: (  # ty: ignore[invalid-assignment]
        preferred,
        supported,
    )
    step = ExactDecimalRows()
    vars(step)["_target"] = (None, {"file_format": requested} if requested else {})
    with Container().injectable_context(caps):
        assert step._loads_as_parquet is expected
