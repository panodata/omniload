(contributing)=

# Contributing

Contributions are welcome. Report bugs or propose features in the
[issue tracker][Issues], or prepare a patch from a development checkout.

## Development environment

Clone the repository and install the package with the development, test, and
connector extras:

```shell
git clone https://github.com/panodata/omniload
cd omniload
uv venv --python 3.14 --seed .venv
source .venv/bin/activate
uv pip install --upgrade --editable='.[full,develop,test]'
```

For core-only work, `.[develop,test]` is enough. Add a connector extra when
you touch it, for example `.[develop,test,oracle]`.

To skip the manual setup, open the repository in the provided
{ref}`Development Container <development-containers>`. It includes the Python
environment, system libraries, ODBC drivers, `tursodb`, and Docker for the
test suite.

## Checks

Use the `poe` tasks instead of ad-hoc commands:

```shell
poe check           # run lint and tests
poe lint            # validate pyproject.toml, run ruff, ty, and gitleaks
poe test            # full pytest suite with coverage and xdist
poe test-fast       # Docker-free lane, excluding integration tests
poe format          # format pyproject.toml and Python code
poe docs-html       # build documentation with warnings as errors
```

Run a single test by node ID:

```shell
poe test 'tests/main/test_api.py::test_run_ingest_sqlite_to_duckdb' -n0 --no-cov
```

Integration tests start databases and emulators with `testcontainers`, so
Docker must be running for `poe test`.

By default, `poe test` loads every source database into every destination
database. Pull requests run a reduced matrix on CI: every source into DuckDB, and
DuckDB into every destination. Tests that read from files, streams, or services
load into DuckDB only, except the few listed as `EVERY_DESTINATION`. All other CI
runs, such as the nightly one, use the full matrix.
Select the reduced matrix locally with an environment variable:

```shell
OMNILOAD_TEST_MATRIX=reduced poe test
```

The databases and the exceptions are defined in `tests/warehouse/settings.py`.

## Documentation

The documentation uses MyST Markdown and Sphinx. Build it locally with
`poe docs-html`, check prose with `poe docs-lint`, and check external links
with `poe docs-linkcheck`. Add user-visible changes to the Unreleased section
of `CHANGELOG.md`.

## Container image

Build a local OCI image from the checkout:

```shell
export BUILDKIT_PROGRESS=plain
docker build --tag=local/omniload --file=release/oci/Dockerfile .
docker run --rm -it local/omniload version
```

See the [contributors](../contributors.md) page for the people behind omniload.

```{toctree}
:maxdepth: 1
:hidden:
devcontainer
```

[Issues]: https://github.com/panodata/omniload/issues
