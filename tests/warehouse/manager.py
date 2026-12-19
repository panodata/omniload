from typing import Any

from testcontainers.community.clickhouse import ClickHouseContainer
from testcontainers.community.cratedb import CrateDBContainer
from testcontainers.community.mongodb import MongoDbContainer
from testcontainers.community.mysql import MySqlContainer
from testcontainers.community.postgres import PostgresContainer

from tests.util.container.impl.clickhouse import ClickhouseService
from tests.util.container.impl.duckdb import EphemeralDuckDb
from tests.util.container.impl.mssql import get_mssql_service
from tests.util.container.model import DockerService
from tests.warehouse.bigquery import BigQueryEmulatorContainer
from tests.warehouse.model import ServiceRegistry

AZURITE_IMAGE = "mcr.microsoft.com/azure-storage/azurite:3.36.0"
#: Azurite rejects any `x-ms-version` newer than the release it ships with, and
#: three clients reach it with their own: the Python SDK arranging fixtures can be
#: pinned to a version Azurite knows (`AZURE_API_VERSION` in the tests), while
#: Arrow's bundled C++ SDK and adlfs (which still serves remote-database staging)
#: cannot, so the emulator is told to serve the request anyway. Repeats the image
#: default, which naming a command replaces.
#: Reachable from the host only when the in-container service binds every
#: interface, which is what the image default does.
# Upstream publishes only the rolling `latest` tag for the emulator image.
BIGQUERY_EMULATOR_IMAGE = "ghcr.io/goccy/bigquery-emulator:latest"
AZURITE_HOST = "0.0.0.0"  # noqa: S104
AZURITE_COMMAND = [
    "azurite",
    "-l",
    "/data",
    "--blobHost",
    AZURITE_HOST,
    "--queueHost",
    AZURITE_HOST,
    "--tableHost",
    AZURITE_HOST,
    "--skipApiVersionCheck",
]
CLICKHOUSE_IMAGE = "docker.io/clickhouse/clickhouse-server:26.5"
COUCHBASE_IMAGE = "docker.io/couchbase:7.6.9"
# Privileged, amd64 only and 12 GB unpacked, so tests/warehouse/db/test_exasol.py
# starts it on demand and only when OMNILOAD_TEST_EXASOL is set.
EXASOL_IMAGE = "docker.io/exasol/docker-db:2026.1.2"
CRATEDB_IMAGE = "docker.io/crate/crate:6.5.3"
FLOCI_IMAGE = "docker.io/floci/floci:1.5.25"
GCS_FAKE_SERVER_IMAGE = "docker.io/fsouza/fake-gcs-server:1.55.1"
KAFKA_IMAGE = "docker.io/confluentinc/cp-kafka:7.6.0"
# MongoDB 8.3 (and 8.0) refuse to start on Linux 6.19 and newer (SERVER-121912),
# which is what the GitHub Actions Ubuntu runners now ship; 8.2 starts.
MONGODB_IMAGE = "docker.io/mongo:8.2"
MYSQL_IMAGE = "docker.io/mariadb:12"
MSSQL_IMAGE = "mcr.microsoft.com/mssql/server:2025-CU6-ubuntu-24.04"
POSTGRESQL_IMAGE = "docker.io/postgres:18-alpine"


def _floci_endpoint(container: Any) -> str:
    return container.get_url()


def _azurite_connection_string(container: Any) -> str:
    return container.get_connection_string()


def _gcs_endpoint(container: Any) -> str:
    return container.get_endpoint_url()


_REMOTE_FILESYSTEM_SERVICES: dict[str, DockerService] | None = None


def get_remote_filesystem_services() -> dict[str, DockerService]:
    """Build the emulator registry only for tests that can use it."""
    global _REMOTE_FILESYSTEM_SERVICES
    if _REMOTE_FILESYSTEM_SERVICES is None:
        from testcontainers.azurite import AzuriteContainer

        from tests.util.container.impl.floci import FlociContainer
        from tests.warehouse.gcs import GCSFakeServerContainer

        _REMOTE_FILESYSTEM_SERVICES = {
            "s3": DockerService(
                "remote-filesystem-s3",
                lambda: FlociContainer(image=FLOCI_IMAGE),
                connection_getter=_floci_endpoint,
            ),
            "azure": DockerService(
                "remote-filesystem-azure",
                lambda: AzuriteContainer(image=AZURITE_IMAGE).with_command(
                    AZURITE_COMMAND
                ),
                connection_getter=_azurite_connection_string,
            ),
            "gcs": DockerService(
                "remote-filesystem-gcs",
                lambda: GCSFakeServerContainer(image=GCS_FAKE_SERVER_IMAGE),
                connection_getter=_gcs_endpoint,
            ),
        }
    return _REMOTE_FILESYSTEM_SERVICES


def _bigquery_endpoint(container: Any) -> str:
    return container.get_endpoint_url()


registry = ServiceRegistry(
    bigquery=DockerService(
        "bigquery",
        lambda: BigQueryEmulatorContainer(BIGQUERY_EMULATOR_IMAGE),
        connection_getter=_bigquery_endpoint,
    ),
    clickhouse=ClickhouseService(
        "clickhouse", lambda: ClickHouseContainer(CLICKHOUSE_IMAGE)
    ),
    cratedb=DockerService(
        "cratedb",
        lambda: CrateDBContainer(
            CRATEDB_IMAGE,
            cmd_opts=[
                # The test suite creates lots of tables which are currently not purged.
                # Raise the default shard limit so the whole suite fits into one cluster.
                ("cluster.max_shards_per_node", "10000"),
            ],
        ),
    ),
    duckdb_source=EphemeralDuckDb(),
    duckdb_destination=EphemeralDuckDb(),
    mongodb=DockerService("mongodb", lambda: MongoDbContainer(MONGODB_IMAGE)),
    mssql=get_mssql_service(MSSQL_IMAGE),
    mysql=DockerService(
        "mysql",
        lambda: MySqlContainer(image=MYSQL_IMAGE, dialect="pymysql", username="root"),
    ),
    postgresql=DockerService(
        "postgres", lambda: PostgresContainer(POSTGRESQL_IMAGE, driver=None)
    ),
)
