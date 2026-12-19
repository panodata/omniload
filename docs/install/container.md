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

The image also includes unixODBC with the PostgreSQL and Microsoft SQL Server
ODBC drivers, and the `oracledb` driver for Oracle. The Oracle driver runs in
thin mode, so it needs no Oracle client libraries.

For managed compute services, see the {ref}`deployment guide <deploy>`.
