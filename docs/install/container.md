(install-container)=

# Container setup

OCI images are published to GitHub Container Registry. The image contains
`omniload[full]`, and the entrypoint is `omniload`, so pass commands and
options directly.

The image works with Docker and Podman:

::::{tab-set}

:::{tab-item} Docker
```shell
# Print the omniload version.
docker run --rm ghcr.io/panodata/omniload:latest version

# Read input.csv and write output.duckdb from the current directory.
docker run --rm -v "$PWD:/work" -w /work ghcr.io/panodata/omniload:latest \
    ingest \
    --source-uri 'file://input.csv' \
    --source-table 'sample' \
    --dest-uri 'duckdb:///output.duckdb' \
    --dest-table 'main.sample'
```
:::

:::{tab-item} Podman
```shell
# Print the omniload version.
podman run --rm ghcr.io/panodata/omniload:latest version

# Read input.csv and write output.duckdb from the current directory.
podman run --rm -v "$PWD:/work" -w /work ghcr.io/panodata/omniload:latest \
    ingest \
    --source-uri 'file://input.csv' \
    --source-table 'sample' \
    --dest-uri 'duckdb:///output.duckdb' \
    --dest-table 'main.sample'
```
:::

::::

The image contains `omniload[full]`, including these database drivers:

- `oracledb` for Oracle, in thin mode, so it needs no Oracle client libraries.
- `ibm-db` and `ibm-db-sa` for IBM Db2 on `linux/amd64`, with `clidriver`
  bundled in the wheel. The `linux/arm64` image omits the IBM Db2 extra.
- `sqlalchemy-exasol` and `pyexasol` for Exasol.
- `pyturso` for Turso.
- `adbcbridge` and unixODBC with the PostgreSQL and Microsoft SQL Server ODBC
  drivers.

The base installation already includes the drivers for the other database
connectors.

For managed compute services, see the {ref}`deployment guide <deploy>`.
