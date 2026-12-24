"""Which database pairs the full and the reduced test matrix select."""

import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from tests import conftest
from tests.warehouse.settings import (
    DESTINATIONS,
    EVERY_DESTINATION,
    MATRIX_VARIABLE,
    SOURCES,
)

ROOT = Path(conftest.__file__).resolve().parent.parent

# SQL Server is a source on Linux only, where its ODBC driver is available.
SQLSERVER = {"sqlserver"} if sys.platform == "linux" else set()

ALL_SOURCES = {"postgres", "duckdb", "mysql8", "bigquery"} | SQLSERVER
ALL_DESTINATIONS = {
    "postgres",
    "duckdb",
    "clickhouse+native",
    "cratedb",
    "bigquery",
}
ALL_PAIRS = {(source, dest) for source in ALL_SOURCES for dest in ALL_DESTINATIONS}
REDUCED_PAIRS = {(source, "duckdb") for source in ALL_SOURCES} | {
    ("duckdb", dest) for dest in ALL_DESTINATIONS
}


def item(nodeid, **params):
    return SimpleNamespace(
        nodeid=nodeid,
        path=ROOT / nodeid.split("::")[0],
        callspec=SimpleNamespace(params=params),
        add_marker=lambda marker: None,
    )


def collect(items):
    """Pass items through the collection hook; return the kept and the deselected."""
    deselected = []
    hook = SimpleNamespace(pytest_deselected=lambda items: deselected.extend(items))
    kept = list(items)
    conftest.pytest_collection_modifyitems(SimpleNamespace(hook=hook), kept)
    return kept, deselected


def selected_pairs():
    items = {
        (source, dest): item(
            f"tests/warehouse/db/test_general.py::test_append[{source}-{dest}]",
            source=SOURCES[source],
            dest=DESTINATIONS[dest],
        )
        for source in SOURCES
        for dest in DESTINATIONS
    }
    kept, deselected = collect(items.values())
    assert len(kept) + len(deselected) == len(items)
    return {pair for pair, candidate in items.items() if candidate in kept}


def selected_destinations(test):
    items = {
        dest: item(f"{test}[{dest}]", dest=service)
        for dest, service in DESTINATIONS.items()
    }
    kept, _ = collect(items.values())
    return {dest for dest, candidate in items.items() if candidate in kept}


@pytest.mark.parametrize("value", [None, "", "full"])
def test_full_matrix_is_the_default_and_selects_every_pair(monkeypatch, value):
    if value is None:
        monkeypatch.delenv(MATRIX_VARIABLE, raising=False)
    else:
        monkeypatch.setenv(MATRIX_VARIABLE, value)
    assert selected_pairs() == ALL_PAIRS
    assert (
        selected_destinations("tests/warehouse/filesystem/test_local.py::test_x")
        == ALL_DESTINATIONS
    )


def test_reduced_matrix_pairs_every_database_with_duckdb(monkeypatch):
    monkeypatch.setenv(MATRIX_VARIABLE, "reduced")
    assert selected_pairs() == REDUCED_PAIRS


def test_reduced_matrix_loads_other_sources_into_duckdb(monkeypatch):
    monkeypatch.setenv(MATRIX_VARIABLE, "reduced")
    for test in (
        "tests/warehouse/filesystem/test_remote.py::test_s3",
        "tests/warehouse/db/test_mongodb.py::test_mongodb_custom_query",
        "tests/stream/test_kafka.py::test_kafka_to_db_incremental",
    ):
        assert selected_destinations(test) == {"duckdb"}, test


def test_reduced_matrix_keeps_every_destination_for_type_checks(monkeypatch):
    monkeypatch.setenv(MATRIX_VARIABLE, "reduced")
    for test in (
        "tests/warehouse/db/test_arrow.py::test_arrow_mmap_to_db_delete_insert",
        "tests/warehouse/db/test_mongodb.py::test_mongodb_source",
        "tests/warehouse/db/test_sample_airbnb.py::test_sample_airbnb_reshape_lane1",
    ):
        assert selected_destinations(test) == ALL_DESTINATIONS, test


def test_every_destination_names_existing_tests():
    """A renamed test would otherwise lose its destinations unnoticed."""
    for entry in EVERY_DESTINATION:
        path, _, name = entry.partition("::")
        definition = f"def {name}(" if name else "def test_"
        assert definition in (ROOT / path).read_text(), entry


def test_reduced_matrix_keeps_tests_without_a_shared_destination(monkeypatch):
    monkeypatch.setenv(MATRIX_VARIABLE, "reduced")
    items = [
        item("tests/warehouse/db/test_turso.py::test_a[x]", value="x"),
        item(
            "tests/warehouse/db/test_mysql.py::test_b[mysql8]", source=SOURCES["mysql8"]
        ),
        SimpleNamespace(
            nodeid="tests/main/test_time.py::test_c",
            path=ROOT / "tests/main/test_time.py",
        ),
    ]
    assert collect(items) == (items, [])


def test_unknown_matrix_stops_the_run(monkeypatch):
    monkeypatch.setenv(MATRIX_VARIABLE, "reducd")
    with pytest.raises(pytest.UsageError, match="full, reduced, not 'reducd'"):
        conftest.pytest_configure(SimpleNamespace())


@pytest.mark.parametrize("matrix", ["full", "reduced"])
def test_the_run_names_its_matrix(monkeypatch, matrix):
    monkeypatch.setenv(MATRIX_VARIABLE, matrix)
    config = SimpleNamespace(option=SimpleNamespace(markexpr=""))
    assert f"database matrix: {matrix}," in conftest.pytest_report_header(config)
    config.option.markexpr = "not integration"
    assert conftest.pytest_report_header(config) is None
