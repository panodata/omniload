"""Text loaded as a decimal with the `pyarrow` backend is exact, or fails the read."""

import sqlite3
import time
from decimal import Decimal

import duckdb
import pyarrow as pa
import pytest
from dlt.sources.sql_database.helpers import get_table_loader_class

from omniload.source.sql_database.loader import DecimalColumn, loader_class
from tests.util import invoke_ingest_command


@pytest.fixture
def load(tmp_path):
    """Load texts from a SQLite column into a decimal column in DuckDB."""

    def run(values):
        with sqlite3.connect(tmp_path / "source.db") as conn:
            conn.execute("CREATE TABLE input (id INTEGER, amount TEXT)")
            conn.executemany("INSERT INTO input VALUES (?, ?)", enumerate(values))
        conn.close()
        return invoke_ingest_command(
            f"sqlite:///{tmp_path}/source.db",
            "main.input",
            f"duckdb:///{tmp_path}/dest.db",
            "main.output",
            sql_backend="pyarrow",
            columns="amount:decimal",
            print_output=False,
        )

    return run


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
    ],
)
def test_a_text_that_does_not_fit_a_decimal_fails_the_read(load, value, digits):
    result = load(["1.5", None, value])
    assert result.exit_code != 0
    assert f"Column 'amount' holds a number with {digits}" in str(result.exception)


def test_texts_that_fit_a_decimal_load_exactly(load, tmp_path):
    largest = "99999999999999999999999999999.999999999"
    result = load([largest, f"-{largest}", "0.5", f"1.5{'0' * 60}", "0.0", None])
    assert result.exit_code == 0, result.exception
    with duckdb.connect(f"{tmp_path}/dest.db") as conn:
        rows = conn.execute("SELECT amount::VARCHAR FROM output ORDER BY id").fetchall()
    assert rows == [
        (largest,),
        (f"-{largest}",),
        ("0.500000000",),
        ("1.500000000",),
        ("0.000000000",),
        (None,),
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
