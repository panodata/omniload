"""BigQuery round trips against the goccy BigQuery emulator."""

from __future__ import annotations

import duckdb
import pytest
from google.auth.credentials import AnonymousCredentials
from google.cloud import bigquery

from omniload.util.bigquery import ensure_emulator_compatibility
from tests.util import invoke_ingest_command
from tests.util.common import as_datetime, get_random_string
from tests.util.db import get_query_result
from tests.warehouse.bigquery import BigQueryEmulatorService
from tests.warehouse.manager import registry


@pytest.fixture(autouse=True)
def bigquery_emulator(monkeypatch):
    """Point BigQuery clients at the shared emulator container."""
    service = registry.bigquery
    assert isinstance(service, BigQueryEmulatorService)
    service.start()
    endpoint = service.endpoint()
    monkeypatch.setenv("BIGQUERY_EMULATOR_HOST", endpoint)
    ensure_emulator_compatibility()
    return endpoint


def _seed_source_database(path, rows):
    with duckdb.connect(str(path)) as connection:
        connection.execute("CREATE SCHEMA IF NOT EXISTS source_data")
        connection.execute(
            "CREATE OR REPLACE TABLE source_data.input "
            "(id INTEGER, val VARCHAR, updated_at DATE)"
        )
        connection.executemany("INSERT INTO source_data.input VALUES (?, ?, ?)", rows)


def test_destination_create_replace(tmp_path):
    dataset = f"testschema_bq_replace_{get_random_string(5)}"
    source_path = tmp_path / "source.duckdb"
    source_uri = f"duckdb:///{source_path}"
    dest_uri = "bigquery://test"

    _seed_source_database(
        source_path,
        [(1, "val1", "2022-01-01"), (2, "val2", "2022-02-01")],
    )
    result = invoke_ingest_command(
        source_uri,
        "source_data.input",
        dest_uri,
        f"{dataset}.output",
        print_output=False,
    )
    assert result.exit_code == 0, result.output

    query = f"SELECT id, val, updated_at FROM {dataset}.output ORDER BY id"
    assert get_query_result(f"bigquery://test/{dataset}", query) == [
        (1, "val1", as_datetime("2022-01-01")),
        (2, "val2", as_datetime("2022-02-01")),
    ]

    # A second replace drops the old row.
    _seed_source_database(source_path, [(1, "val1_updated", "2022-03-01")])
    result = invoke_ingest_command(
        source_uri,
        "source_data.input",
        dest_uri,
        f"{dataset}.output",
        print_output=False,
    )
    assert result.exit_code == 0, result.output
    assert get_query_result(f"bigquery://test/{dataset}", query) == [
        (1, "val1_updated", as_datetime("2022-03-01")),
    ]


@pytest.mark.parametrize(
    "source_table",
    ["{dataset}.input", "query:SELECT * FROM {dataset}.input"],
)
def test_source_table_and_query(tmp_path, source_table):
    dataset = f"testschema_bq_source_{get_random_string(5)}"
    client = bigquery.Client(
        "test",
        credentials=AnonymousCredentials(),
        location="US",
    )
    client.create_dataset(bigquery.Dataset(f"test.{dataset}"))
    client.query(
        f"CREATE TABLE {dataset}.input (id INT64, name STRING, updated_at DATE)"
    ).result()
    client.query(
        f"INSERT INTO {dataset}.input VALUES "
        "(1, 'Alice', DATE '2022-01-01'), "
        "(2, 'Bob', DATE '2022-02-01')"
    ).result()

    dest_path = tmp_path / "warehouse.duckdb"
    result = invoke_ingest_command(
        f"bigquery://test/{dataset}",
        source_table.format(dataset=dataset),
        f"duckdb:///{dest_path}",
        "main.output",
        print_output=False,
    )
    assert result.exit_code == 0, result.output

    with duckdb.connect(str(dest_path), read_only=True) as connection:
        rows = connection.execute(
            "SELECT id, name, updated_at FROM main.output ORDER BY id"
        ).fetchall()
    assert rows == [
        (1, "Alice", as_datetime("2022-01-01")),
        (2, "Bob", as_datetime("2022-02-01")),
    ]
