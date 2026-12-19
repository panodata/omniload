(deploy)=

# Deployment

omniload runs as a CLI process, so it fits a scheduled job, a container task,
or a serverless function. These pages cover the published container image and
recipes for managed compute services.

## Container image

OCI images are published to GitHub Container Registry. The image contains
`omniload[full,pulsar]` and the entrypoint is `omniload`, so pass subcommands
and options directly. The Debian 13 base provides glibc 2.41 on both
`linux/amd64` and `linux/arm64`, so both architectures support the Pulsar
plugin; see the
[optional dependency policy](../decisions/ADR-003-native-optional-dependencies.md):

```shell
docker run --rm ghcr.io/panodata/omniload:latest version
```

For a job that reads or writes local files, mount the working directory:

```shell
docker run --rm -v "$PWD:/work" -w /work ghcr.io/panodata/omniload:latest \
    ingest \
    --source-uri 'file://input.csv' \
    --source-table 'sample' \
    --dest-uri 'duckdb:///output.duckdb' \
    --dest-table 'main.sample'
```

The image also includes unixODBC with the PostgreSQL and Microsoft SQL Server
ODBC drivers.

## Managed runtimes

- [Managed runtimes](managed/index.md): recipes that build an image, provision
  the service, and run one bounded job per invocation.
- [Lambda container image](managed/aws-lambda.md): run one job on AWS Lambda.

```{toctree}
:maxdepth: 1
:hidden:
managed/index
```
