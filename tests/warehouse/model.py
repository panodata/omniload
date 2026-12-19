import dataclasses
from typing import Optional

from tests.util.container.model import AbstractService


@dataclasses.dataclass
class ServiceRegistry:
    """Registry for all services."""

    bigquery: Optional[AbstractService]
    clickhouse: Optional[AbstractService]
    cratedb: Optional[AbstractService]
    duckdb_source: Optional[AbstractService]
    duckdb_destination: Optional[AbstractService]
    mongodb: Optional[AbstractService]
    mssql: Optional[AbstractService]
    mysql: Optional[AbstractService]
    postgresql: Optional[AbstractService]
