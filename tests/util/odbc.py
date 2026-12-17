"""What the tests of the SQL backends that read through an ODBC driver share."""

import contextlib
import os
import shutil
import subprocess
from collections.abc import Generator

import pytest

from tests.warehouse.manager import registry

CRATEDB_IMAGE = "docker.io/crate/crate:5.10.11"


def _registered_odbc_drivers() -> set[str]:
    odbcinst = shutil.which("odbcinst")
    if not odbcinst:
        return set()
    out = subprocess.run(  # noqa: S603
        [odbcinst, "-q", "-d"], capture_output=True, text=True, check=False
    ).stdout
    return {line.strip("[]") for line in out.splitlines() if line.startswith("[")}


def _psqlodbc_available() -> bool:
    return bool(os.environ.get("OMNILOAD_ODBC_DRIVER_POSTGRESQL")) or (
        "PostgreSQL Unicode" in _registered_odbc_drivers()
    )


def _msodbcsql_available() -> bool:
    return bool(os.environ.get("OMNILOAD_ODBC_DRIVER_MSSQL")) or (
        "ODBC Driver 18 for SQL Server" in _registered_odbc_drivers()
    )


needs_psqlodbc = pytest.mark.skipif(
    not _psqlodbc_available(), reason="psqlodbc is not installed"
)

needs_mssql = pytest.mark.skipif(
    registry.mssql is None or not _msodbcsql_available(),
    reason="SQL Server container or its ODBC driver not available",
)


def psqlodbc_driver() -> str:
    return os.environ.get("OMNILOAD_ODBC_DRIVER_POSTGRESQL", "PostgreSQL Unicode")


def postgresql_uri() -> str:
    assert registry.postgresql is not None
    return registry.postgresql.start()


@contextlib.contextmanager
def postgresql_database() -> Generator[str]:
    """A database of its own, whose sessions are not in UTC unless told to be.

    psqlodbc returns a `timestamptz` in the session's zone, without saying so. The
    database is not the shared one, whose zone the tests of other modules read. The
    URI names psycopg2, which the `pyarrow` backend the tests compare with reads
    `infinity` through on every SQLAlchemy version; psycopg 3, SQLAlchemy 2.1's
    default, refuses it.
    """
    import sqlalchemy as sa

    from tests.util.common import get_random_string

    uri = postgresql_uri()
    name = f"odbc_{get_random_string(5)}"
    admin = sa.create_engine(uri, isolation_level="AUTOCOMMIT")
    with admin.connect() as conn:
        conn.exec_driver_sql(f"CREATE DATABASE {name}")
        conn.exec_driver_sql(
            f"ALTER DATABASE {name} SET timezone TO 'America/New_York'"
        )
    try:
        yield (
            sa.make_url(uri)
            .set(drivername="postgresql+psycopg2", database=name)
            .render_as_string(hide_password=False)
        )
    finally:
        with admin.connect() as conn:
            conn.exec_driver_sql(f"DROP DATABASE {name} WITH (FORCE)")
        admin.dispose()


def mssql_uri() -> str:
    assert registry.mssql is not None
    return registry.mssql.start()


def duckdb_uri() -> str:
    assert registry.duckdb_destination is not None
    return registry.duckdb_destination.start()


@contextlib.contextmanager
def cratedb_with_both_ports() -> Generator[dict[str, str]]:
    """CrateDB with both its HTTP (4200) and PostgreSQL wire (5432) ports mapped.

    The container maps the wire-protocol port somewhere random, so the ODBC connection
    string is given explicitly, as the docs show for a non-default port.
    """
    from testcontainers.core.container import DockerContainer
    from testcontainers.core.waiting_utils import wait_for_logs

    container = (
        DockerContainer(CRATEDB_IMAGE)
        .with_exposed_ports(4200, 5432)
        # CrateDB places no shard on a disk over 90% full, and its tests would hang.
        .with_command(
            "-Cdiscovery.type=single-node"
            " -Ccluster.routing.allocation.disk.threshold_enabled=false"
        )
    )
    with container:
        wait_for_logs(container, "started", timeout=120)
        host = container.get_container_host_ip()
        yield {
            "http": f"crate://crate@{host}:{container.get_exposed_port(4200)}/?ssl=false",
            "wire": f"crate://crate@{host}:{container.get_exposed_port(5432)}/",
            "odbc_uri": f"Driver={{{psqlodbc_driver()}}};Server={host};"
            f"Port={container.get_exposed_port(5432)};Database=doc;Uid=crate;",
        }
