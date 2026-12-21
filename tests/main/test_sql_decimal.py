"""Text loaded as a decimal with the `pyarrow` backend is exact, or fails the read."""

import sqlite3
from decimal import Decimal

import duckdb
import pyarrow as pa
import pytest

from omniload.source.sql_database.loader import DecimalColumn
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


# Arrow's cast to `decimal(38, 9)` turns each of these into another number.
@pytest.mark.parametrize(
    "value",
    [
        "6722340452780759740568693517716367",
        "-6722340452780759740568693517716367",
        "1.5e34",
        "805976875277782991122449724805941876202603674",
        "38105690283174872816023240405872588701101707906539959271905728061699713536334",
    ],
)
def test_a_text_too_large_for_a_decimal_fails_the_read(load, value):
    result = load(["1.5", None, value])
    assert result.exit_code != 0
    assert "Column 'amount' holds a number with" in str(result.exception)


def test_texts_that_fit_a_decimal_load_exactly(load, tmp_path):
    largest = "99999999999999999999999999999.999999999"
    result = load([largest, f"-{largest}", "0.5", "0.0", None])
    assert result.exit_code == 0, result.exception
    with duckdb.connect(f"{tmp_path}/dest.db") as conn:
        rows = conn.execute("SELECT amount::VARCHAR FROM output ORDER BY id").fetchall()
    assert rows == [
        (largest,),
        (f"-{largest}",),
        ("0.500000000",),
        ("0.000000000",),
        (None,),
    ]


def test_a_text_that_is_no_number_fails_the_conversion(load):
    result = load(["1.5", "n/a"])
    assert result.exit_code != 0
    assert "holds a number" not in str(result.exception)


@pytest.mark.parametrize(
    "value", [None, Decimal("0E-76"), Decimal("0.5"), "0", "0.5", "n/a"]
)
def test_a_type_without_whole_digits_takes_a_fraction(value):
    """dlt gives a `NUMERIC(77, 77)` this type."""
    DecimalColumn(0, "ratio", pa.decimal256(76, 76)).check([(value,)])
