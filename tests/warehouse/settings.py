"""The databases the integration tests run against, and which pairs of them.

To add a database, add it to `SOURCES` or `DESTINATIONS`. Both matrices follow.
`tests/main/test_database_matrix.py` pins them, so add its name there too.
"""

import os
from collections.abc import Mapping
from typing import Any

from tests.warehouse.manager import registry

SOURCES = {
    "postgres": registry.postgresql,
    "duckdb": registry.duckdb_source,
    "mysql8": registry.mysql,
    "bigquery": registry.bigquery,
}
DESTINATIONS = {
    "postgres": registry.postgresql,
    "duckdb": registry.duckdb_destination,
    "clickhouse+native": registry.clickhouse,
    "cratedb": registry.cratedb,
    "bigquery": registry.bigquery,
}

if registry.mssql is not None:
    SOURCES.update({"sqlserver": registry.mssql})

MATRIX_VARIABLE = "OMNILOAD_TEST_MATRIX"
MATRICES = {
    "full": "every source into every destination",
    "reduced": "every source into DuckDB, and DuckDB into every destination",
}

#: Tests without a database as their source load into DuckDB only in the reduced
#: matrix. These modules and tests keep every destination, because they load nested
#: values, lists, child tables, and floats, which no test loads from DuckDB into every
#: destination.
EVERY_DESTINATION = {
    "tests/warehouse/db/test_arrow.py",
    "tests/warehouse/db/test_mongodb.py::test_mongodb_source",
    "tests/warehouse/db/test_sample_airbnb.py",
}


def selected_matrix() -> str:
    """Return the matrix to run: `full`, unless the environment names another one."""
    matrix = os.environ.get(MATRIX_VARIABLE) or "full"
    if matrix not in MATRICES:
        raise ValueError(
            f"{MATRIX_VARIABLE} must be one of {', '.join(MATRICES)}, not {matrix!r}"
        )
    return matrix


def in_reduced_matrix(nodeid: str, params: Mapping[str, Any]) -> bool:
    """Return whether the reduced matrix includes a test with these parameters.

    A test takes its databases through the parameters `source` and `dest`.
    """
    if params.get("dest") not in DESTINATIONS.values():
        return True
    if params["dest"] is DESTINATIONS["duckdb"]:
        return True
    if "source" in params:
        return params["source"] is SOURCES["duckdb"]
    return not EVERY_DESTINATION.isdisjoint(
        {nodeid.split("::")[0], nodeid.split("[")[0]}
    )
