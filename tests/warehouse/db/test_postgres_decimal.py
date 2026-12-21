"""PostgreSQL numbers load exactly with the `pyarrow` backend, or fail the read."""

import re

import duckdb
import pytest
import sqlalchemy

from tests.util import invoke_ingest_command
from tests.util.common import get_random_string
from tests.warehouse.manager import registry

# Arrow's cast to `decimal(38, 9)` turns this one into another number.
LARGE = "6722340452780759740568693517716367"


@pytest.fixture
def load(tmp_path):
    """Put numbers into a PostgreSQL column and load its table into DuckDB."""
    assert registry.postgresql is not None
    source_uri = registry.postgresql.start()
    schema = f"testschema_decimal_{get_random_string(5)}"
    engine = sqlalchemy.create_engine(source_uri)
    dest = tmp_path / "warehouse.duckdb"

    def run(sql_type, numbers, dest_uri=f"duckdb:///{dest}", **options):
        with engine.begin() as conn:
            conn.exec_driver_sql(f"DROP TABLE IF EXISTS {schema}.input")
            conn.exec_driver_sql(
                f'CREATE TABLE {schema}.input (id INTEGER, "Total" {sql_type})'
            )
            for row in enumerate(numbers):
                conn.exec_driver_sql(f"INSERT INTO {schema}.input VALUES (%s, %s)", row)
        result = invoke_ingest_command(
            source_uri,
            f"{schema}.input",
            dest_uri,
            f"{schema}.output",
            print_output=False,
            **{"sql_backend": "pyarrow", **options},
        )
        if result.exit_code != 0:
            return result
        with duckdb.connect(str(dest)) as conn:
            return conn.execute(
                f"SELECT total::VARCHAR FROM {schema}.output ORDER BY id"
            ).fetchall()

    with engine.begin() as conn:
        conn.exec_driver_sql(f"CREATE SCHEMA {schema}")
    yield run
    with engine.begin() as conn:
        conn.exec_driver_sql(f"DROP SCHEMA {schema} CASCADE")
    engine.dispose()


@pytest.mark.parametrize("sign", ["", "-"])
@pytest.mark.parametrize("columns", [None, "Total:decimal"])
def test_a_number_too_large_for_its_type_fails_the_read(load, sign, columns):
    result = load("NUMERIC", ["1.5", None, f"{sign}{LARGE}"], columns=columns)
    assert result.exit_code != 0
    message = str(result.exception)
    assert "Column 'Total' holds a number with 34 digits" in message
    assert "room for 29" in message


def test_the_message_names_a_way_to_load_the_number(load):
    # The second is the largest unsigned number of 256 bits.
    numbers = [LARGE, str(2**256 - 1), "-0.000000000001", None]
    message = str(load("NUMERIC", numbers).exception)
    backend, columns = re.findall(
        r"--sql-backend (\w+) --columns ([\w ]+:\w+)", message
    )[0]
    rows = load("NUMERIC", numbers, sql_backend=backend, columns=columns)
    assert [value for (value,) in rows[:2]] == numbers[:2]
    assert float(rows[2][0]) == -1e-12
    assert rows[3] == (None,)


def test_a_number_that_fits_loads_exactly(load):
    largest = "99999999999999999999999999999.999999999"
    rows = load("NUMERIC", [largest, f"-{largest}", "0.000000001", "0", None])
    assert rows == [
        (largest,),
        (f"-{largest}",),
        ("0.000000001",),
        ("0.000000000",),
        (None,),
    ]


def test_a_declared_precision_keeps_all_digits(load):
    numbers = [LARGE, f"-{LARGE}", "9" * 38]
    assert load("NUMERIC(38, 0)", numbers) == [(number,) for number in numbers]


def test_bigdecimal_is_checked_as_well(load):
    """Its precision comes from the user, so the database has not checked the numbers."""
    assert registry.postgresql is not None
    # Arrow's cast to `decimal(76, 38)` turns this one into another number.
    result = load(
        "NUMERIC(60, 0)",
        ["450959266040883530127008895190030178397906587"],
        dest_uri=registry.postgresql.start(),
        columns="Total:bigdecimal",
    )
    assert result.exit_code != 0
    assert "45 digits" in str(result.exception)
    assert "room for 38" in str(result.exception)


def test_a_masked_table_is_checked_as_well(load):
    result = load("NUMERIC", [LARGE], mask="id:hash")
    assert result.exit_code != 0
    assert "Column 'Total' holds a number with 34 digits" in str(result.exception)
