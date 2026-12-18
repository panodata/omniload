"""A `postgres://` source URI loads what `postgresql://` loads."""

import duckdb
import pytest
import sqlalchemy

from tests.util import invoke_ingest_command
from tests.util.common import get_random_string
from tests.warehouse.manager import registry


@pytest.fixture
def widgets():
    """Create a small source table and yield its canonical URI and schema."""
    assert registry.postgresql is not None
    source_uri = registry.postgresql.start()
    schema = f"testschema_scheme_{get_random_string(5)}"
    engine = sqlalchemy.create_engine(source_uri)
    with engine.begin() as conn:
        conn.exec_driver_sql(f"CREATE SCHEMA {schema}")
        conn.exec_driver_sql(
            f"CREATE TABLE {schema}.input (id INTEGER PRIMARY KEY, name TEXT)"
        )
        conn.exec_driver_sql(f"INSERT INTO {schema}.input VALUES (1, 'a'), (2, 'b')")
    yield source_uri, schema
    with engine.begin() as conn:
        conn.exec_driver_sql(f"DROP SCHEMA {schema} CASCADE")
    engine.dispose()


@pytest.mark.parametrize("table", ["{}.input", "query:SELECT * FROM {}.input"])
def test_postgres_scheme_loads_rows(widgets, tmp_path, table):
    source_uri, schema = widgets
    assert source_uri.startswith("postgresql://")
    dest = tmp_path / "warehouse.duckdb"

    result = invoke_ingest_command(
        source_uri.replace("postgresql://", "postgres://", 1),
        table.format(schema),
        f"duckdb:///{dest}",
        "main.output",
        print_output=False,
    )

    assert result.exit_code == 0, result.output
    with duckdb.connect(str(dest), read_only=True) as connection:
        loaded = connection.execute(
            "SELECT id, name FROM main.output ORDER BY id"
        ).fetchall()
    assert loaded == [(1, "a"), (2, "b")]
