# Agent Guidelines

## General

Read and follow the vendored [`general` agent skill](.agents/skills/general/SKILL.md)
before working in this repository. It is synced from
[`metagestalt/glim`](https://github.com/metagestalt/glim/blob/main/skills/general/SKILL.md).

## Project

omniload is a polyglot data loader built on [dlt]. It copies data between any
source and any destination through a Typer CLI and a URI scheme, with an
embeddable Python API. These guidelines apply to the whole repository.

### Setup

Create the Python environment and install the development,
test, and connector extras:

```sh
uv venv --python 3.14 --seed .venv
source .venv/bin/activate
uv pip install --upgrade --editable='.[full,develop,test]'
```

For core-only work, `.[develop,test]` is enough. Add a connector extra when you
touch it, for example `uv pip install --editable='.[develop,test,oracle]'`.

The Sphinx tasks below install `docs/requirements.txt` themselves. `poe docs-lint`
also needs the [Vale] binary on `PATH`; install it separately, for example with
`brew install vale` on macOS or from the [Vale releases].

Integration tests start databases and emulators with `testcontainers`; Docker
must be running.

### Commands

Use the `poe` tasks instead of ad-hoc invocations:

```sh
poe check           # run lint and tests
poe lint            # validate pyproject.toml, run ruff, ty, and gitleaks
poe test            # run the full pytest suite, with coverage and xdist
poe test-fast       # run the Docker-free lane, excluding `integration` tests
poe format          # format pyproject.toml and Python code
poe docs-html       # build documentation with warnings as errors
poe docs-linkcheck  # check external links
poe docs-lint       # lint prose with Vale
poe docs-autobuild  # rebuild and serve documentation on change
poe release         # build and upload the package (maintainers)
poe docker-shell    # open an interactive container for manual checks
```

Run a single Python test by node ID:

```sh
poe test 'tests/main/test_api.py::test_run_ingest_sqlite_to_duckdb'
```

Add `-n0 --no-cov` while iterating when you do not need coverage:

```sh
poe test 'tests/main/test_api.py::test_run_ingest_sqlite_to_duckdb' -n0 --no-cov
```

### Repository layout

```
.github/workflows/         CI and release workflows; release-pypi.yml publishes packages to PyPI
docs/                      Sphinx/MyST documentation
examples/                  Deployment recipes such as AWS Lambda
release/oci/               OCI image build, published by .github/workflows/release-oci.yml to GHCR
src/omniload/core/         Connector protocols, lazy connector registry and factory, SQL source router, table-name parsing, and run reporting
src/omniload/source/       One package per source
src/omniload/target/       One package per destination
src/omniload/codec/        Masking, filtering, and reshape transforms
src/omniload/util/         Shared authentication, HTTP, logging, notification, spinner, time, and Turso helpers
src/omniload/api.py        run_ingest, the single programmatic ingest implementation
src/omniload/main.py       Typer CLI
src/omniload/model.py      LoadRequest, enums, and shared constants
src/omniload/error.py      Public exceptions
tests/main/                Core and unit tests
tests/warehouse/           Database and filesystem integration matrix
tests/saas/                SaaS connector tests
tests/stream/              Stream connector tests
tests/rsync/               Rsync connector tests
```

- Most source packages have an `api.py` entry class implementing
  `SourceProtocol.dlt_source()`, plus optional `adapter.py`, `helpers.py`,
  `model.py`, or `settings.py` modules.
- Register new sources in `sources` in `src/omniload/core/registry.py`. SQL source
  schemes go in `SQL_SOURCE_SCHEMES` and `SOURCE_CAPABILITIES` in the same
  module, so the factory routes them through `SqlSourceRouter`.
- Register new destinations in `destinations` in
  `src/omniload/core/registry.py`. SQL destinations subclass
  `GenericSqlDestination` from `src/omniload/target/model.py`; other
  destinations implement `DestinationProtocol`.
- The filesystem family (`file://`, `s3://`, `gs://`, ...) comes from
  [dlt-filesystem] and is registered in the same registry; use its shared
  readers instead of adding a parallel file-format implementation.
- When adding a source or destination, read the closest existing connector
  first.

### Guidelines

- **Lazy imports.** Keep heavy and optional imports lazy, inside the function
  that needs them, so `import omniload` and the CLI stay fast. Use `LazyRegistry`
  for connectors.
- **Optional dependencies.** Put optional connector dependencies in an extra in
  `pyproject.toml`, import them lazily, and keep the base installation working
  without them.
- **Python dependencies.** Prefer [dlt] before adding another dependency when it
  covers the data loading concern.
- **Request model.** `LoadRequest` in `src/omniload/model.py` is the canonical
  request model.
- **Connector protocols.** Implement connectors against `SourceProtocol` and
  `DestinationProtocol` in `src/omniload/core/model.py`. Subclass
  `GenericSqlDestination` for ordinary SQL destinations.
- **CLI.** Follow Typer idioms — functions and `Annotated` options — for the CLI.
- **Single ingest implementation.** Keep `run_ingest` as the single ingest
  implementation; `main.py` translates CLI input and reports errors.
- **Errors.** Use typed, structured failures with specific, actionable messages:
  raise `ValidationError` for invalid requests and `IngestJobError` for failed
  load jobs. Reject invalid requests and unsupported option combinations up
  front, including under `--dry-run`; never silently ignore a requested option.
- **Validation boundaries.** Validate untrusted input at the CLI, Python API,
  URI, configuration, file, and external-service boundaries. Do not add runtime
  validation or fallback behavior solely for values internal typed interfaces
  guarantee.
- **Explicit defaults.** Resolve default values explicitly in the owning request
  model or connector settings, not as a hidden fallback inside the load path.
- **No hardcoded tunables.** Keep deployment-varying choices in `LoadRequest`,
  CLI options, or connector settings; keep protocol constants and security
  invariants fixed.
- **Public API changes.** Update every in-repo consumer and affected
  documentation. Record externally visible breaking changes in
  `CHANGELOG.md`.
- **Python compatibility.** Keep code compatible with Python 3.10 and newer; see
  `requires-python` in `pyproject.toml` and the CI matrix in
  `.github/workflows/tests.yml` for the versions currently tested.

### Tests

- Prefer integration tests over unit tests where applicable, and use the real
  fixtures in `tests/conftest.py` instead of mocks. The shared fixtures boot
  the selected databases and emulators once per session.
- `tests/warehouse` is marked `integration` automatically and needs Docker.
  `poe test-fast` skips that lane; `poe test` includes it.
- `OMNILOAD_TEST_MATRIX=reduced` pairs every database with DuckDB only, as CI does
  on pull requests; unset, every source loads into every destination. Add databases
  to `SOURCES` or `DESTINATIONS` in `tests/warehouse/settings.py`.
- Some connector tests need credentials. They read `OMNILOAD_TEST_*` variables
  listed in `test.env.template` and skip when the variable is unset.
- The suite runs under pytest-xdist with coverage by default. `poe test` passes
  `--numprocesses auto`; use `-n0 --no-cov` only for a focused run.
- Markers are `integration` and `odbc`. Add the marker when a test needs Docker,
  external credentials, or an ODBC driver manager.

### Documentation

- The documentation is written in MyST Markdown. It uses Sphinx for rendering
  and Read the Docs for publishing.
- For a new connector, add a page under
  `docs/connect/{api,database,filesystem,format,stream}/` and link it from that
  category's index. For features, add a page or section under `docs/feature`.
- Verify documentation with `poe docs-html`. Run `poe docs-lint` for prose and
  `poe docs-linkcheck` when changing links.
- Do not hand-edit generated files under `docs/_build` or `dist`.
- Do not forget to populate `docs/redirects/__init__.py` about all relocations
  accordingly, when possible.
- If you control a PR description and the patch touches documentation under
  `docs/`, include a section like the following above `## References`:
  ```markdown
  ## Preview
  - https://omniload--546.org.readthedocs.build/install/managed/aws-lambda.html
  ```
  The link points to the Read the Docs preview URL closest to the changed files
  in `docs/` of that PR. Do not announce changes to `CHANGELOG.md`.

### Secrets

- Never commit credentials or force-add ignored local files such as `test.env`
  or `secrets.toml`.
- Credential-backed tests and examples read `OMNILOAD_TEST_*` variables listed in
  `test.env.template` and skip when the variable is unset unless they explicitly
  require the service.
- Check whether `.gitleaksignore` needs an update when adding fixtures or
  examples. `poe lint` runs gitleaks to catch findings locally.

### Before Finishing

- Run `poe lint` and the relevant tests. Match checks to the changed surface:
  focused tests while iterating, `poe test-fast` for the Docker-free lane, and
  `poe test` when integration behavior changes.
- Do not default to the full suite or repeat a passing check; CI owns exhaustive
  coverage and the platform matrix.
- Update documentation and `CHANGELOG.md` when needed.



[dlt]: https://github.com/dlt-hub/dlt
[dlt-filesystem]: https://github.com/dlt-contrib/dlt-filesystem
[Vale]: https://vale.sh/docs/install
[Vale releases]: https://github.com/errata-ai/vale/releases
