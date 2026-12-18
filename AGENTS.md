# Agent Guidelines

## General

Useful for all projects.

### Guidelines

- You are an excellent software architect. Your job is to write high-quality
  and low-maintenance code based on contemporary software design paradigms
  and practices mixed with pragmatic execution.
- "Naming things" is important. Please adopt the jargon of the project from its
  documentation and code, but also suggest wording changes for concepts and
  things if details can be improved.
- Prefer small, focused changes. Leave touched code better than you found it.
- Keep this file current when project conventions change.

## Gathering Context

Code alone is not enough. After reading it, either in a `src/` directory, or
sometimes on the root folder, also take the documentation into consideration,
mostly stored into a folder called `docs/` or `doc/`.

### Human Communications

- Write any prose in concise language and active voice; avoid yapping
  and filler. Dial down temperature and verboseness.
- Write so the reader can quickly understand the matter or issue without
  reading too closely. Avoid flattery, do not give any comments that are
  not helpful to the reader.
- When someone says "submit a patch", they usually mean "please commit,
  push, and create or update a PR".
- Use [Conventional Commits] for commit messages:
  `type(scope): imperative summary`. Types include `feat`, `fix`, `chore`,
  `docs`, `test`, `ci`, `build`, `perf`, and `refactor`; the scope names the
  touched area, such as `core`, `api`, `saas`, `source/<name>`, or
  `target/<name>`. Example:
  `fix(api): report source validation errors as ValidationError`. Keep each
  commit focused.
- End public-facing communications (replies, reviews, and PR descriptions)
  with an italic disclaimer. Include the finding count and model name when known.
  Report tests or runtime checks only if performed.
  For a review, include the reviewed commit, model, and review scope when known.
  Omit unknown details; do not guess.
  Example format (description and reply): *Generated using [model].
  [N] findings. Please verify.*
  Example format (review): *Generated review of [commit] using [model] ([scope]).
  [N] findings. Please verify.*
  Example (scope): `direct, diff + codebase + tests + runtime + cross-validated: GPT-6.1-Sol`
- If you control a PR description and the patch touches the documentation
  under `docs/`, include a section like the following. The link points to
  the Read the Docs preview URL closest to the changed files in `docs/` of
  that PR:
  ```markdown
  ## Preview
  https://omniload--546.org.readthedocs.build/install/managed/aws-lambda.html
  ```

### Programming Anything

- Write concise and modular code.
- Prefer object-oriented code where possible.
- Use object composition instead of overloading classes with
  too much functionality.
- Extract shared logic when a second caller appears (DRY);
  avoid abstractions for a single caller.
- Refactor only code you are already changing. Avoid drive-by rewrites.
- Add brief inline comments across the board to explain code concisely,
  in all programming and markup languages.
- Add sensible and concise docstrings on classes, methods, and functions.
  In situations that satisfy it, be more verbose but easy to understand.
- Don't be shy: Some of your colleagues are quick to add their code
  using lots of private functions and methods. That reads weird,
  let's use object composition which is not too hard.

### Programming Python

- Before writing any Python code, do an expert search on [PyPI] to check
  if existing code can be reused. Prefer the standard library and dlt
  before adding a dependency.
- Use dataclasses and enums for transient entities.
  Use [attrs] and [cattrs] where the surrounding package already does.
- Document modules, classes, and functions with Python docstrings.
- Use [uv] for Python environments. Non-interactive shells do not keep
  the activation, so prefix commands with `uv run`.

## Project

Useful for the omniload project.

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
must be running. Credential-backed tests read `OMNILOAD_TEST_*` variables; use
`test.env.template` as the list and export what you need. Never commit
credentials or force-add ignored local files such as `test.env` or `secrets.toml`.

### Commands

Use the `poe` tasks instead of ad-hoc invocations:

```sh
poe check           # run lint and tests
poe lint            # validate pyproject.toml, run ruff, and run ty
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

### Architecture

- `src/omniload/core` contains connector protocols, the lazy connector registry
  and factory, the SQL source router, table-name parsing, and run reporting.
- `src/omniload/source` contains one package per source. Most have an `api.py`
  entry class implementing `SourceProtocol.dlt_source()`, plus optional
  `adapter.py`, `helpers.py`, `model.py`, or `settings.py` modules. Register new
  sources in `sources` in `src/omniload/core/registry.py`. SQL source schemes go
  in `SQL_SOURCE_SCHEMES` and `SOURCE_CAPABILITIES` in the same module, so the
  factory routes them through `SqlSourceRouter`.
- `src/omniload/target` contains one package per destination. SQL destinations
  subclass `GenericSqlDestination` from `src/omniload/target/model.py`; other
  destinations implement `DestinationProtocol`. Register new destinations in
  `destinations` in `src/omniload/core/registry.py`.
- `src/omniload/codec` contains masking, filtering, and reshape transforms.
- `src/omniload/util` contains shared authentication, HTTP, logging,
  notification, spinner, time, and Turso helpers.
- `src/omniload/api.py` contains `run_ingest`, the single programmatic ingest
  implementation. `src/omniload/main.py` is the Typer CLI, `src/omniload/model.py`
  holds `LoadRequest`, enums, and shared constants, and `src/omniload/error.py`
  holds the public exceptions.
- The filesystem family (`file://`, `s3://`, `gs://`, ...) comes from
  [dlt-filesystem] and is registered in the same registry. Use its shared
  readers instead of adding a parallel file-format implementation.
- `tests/main` contains core and unit tests, `tests/warehouse` the database and
  filesystem integration matrix, and `tests/saas`, `tests/stream`, and
  `tests/rsync` connector-specific suites.
- `docs` contains the Sphinx/MyST documentation.
- `release/oci` contains the OCI image build, published by `.github/workflows/release-oci.yml`
  to the GitHub Container Registry; `.github/workflows/release-pypi.yml` publishes packages to
  PyPI. `examples` contains deployment recipes such as AWS Lambda.

### For Example

When adding a source or destination, read the closest existing connector first.

- `src/omniload/source/asana` — SaaS REST API with resource selection and a
  credential in the URI.
- `src/omniload/source/sql_database` — SQL sources across the SQLAlchemy,
  PyArrow, ConnectorX, adbcbridge, and arrow_odbc backends.
- `src/omniload/source/csv` — a narrow format-restricted subclass of the shared
  filesystem source.
- `src/omniload/source/mongodb` — Arrow-batch source used by masking and reshape.
- `src/omniload/source/kafka` — stream source with message decoding.
- `src/omniload/target/postgresql` — SQL destination built on
  `GenericSqlDestination`.
- `src/omniload/target/elasticsearch` — custom destination adapter.

### Guidelines

- Keep heavy and optional imports lazy, inside the function that needs them, so
  `import omniload` and the CLI stay fast. Use `LazyRegistry` for connectors.
- Put optional connector dependencies in an extra in `pyproject.toml`, import
  them lazily, and keep the base installation working without them.
- `LoadRequest` in `src/omniload/model.py` is the canonical request model.
- Implement connectors against `SourceProtocol` and `DestinationProtocol` in
  `src/omniload/core/model.py`. Subclass `GenericSqlDestination` for ordinary SQL
  destinations.
- Follow Typer idioms — functions and `Annotated` options — for the CLI.
- Keep `run_ingest` as the single ingest implementation; `main.py` translates
  CLI input and reports errors.
- Raise `ValidationError` for invalid requests and `IngestJobError` for failed
  load jobs.
- Keep code compatible with Python 3.10 and newer; see `requires-python` in
  `pyproject.toml` and the CI matrix in `.github/workflows/tests.yml` for the
  versions currently tested.

### Tests

- Prefer integration tests over unit tests where applicable, and use the real
  fixtures in `tests/conftest.py` instead of mocks. The shared fixtures boot
  the selected databases and emulators once per session.
- `tests/warehouse` is marked `integration` automatically and needs Docker.
  `poe test-fast` skips that lane; `poe test` includes it.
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
- Add an entry to `docs/changelog.md` under `## in progress` for features and
  important user-visible changes. Prefix the past-tense summary with the affected area,
  e.g. `Core: ...`, `SQL: ...`, `Oracle: ...`, `Masking: ...`, or
  `Security: ...`; the list is not exhaustive. Do not add entries for minor
  changes or refactorings, but _do_ add entries for bugfixes.
  Example format: `Area: Past-tense summary`.
- Do not hand-edit generated files under `docs/_build` or `dist`.
- Do not forget to populate `docs/redirects/__init__.py` about all relocations
  accordingly, when possible.

### Security

- Check if updates to `.gitleaksignore` are needed. The check is not included
  into `poe lint` yet.

### Before Finishing

- Run `poe lint` and the relevant tests.
- Confirm new behavior has test coverage.
- Update documentation and `docs/changelog.md` when needed.



[attrs]: https://github.com/python-attrs/attrs
[cattrs]: https://github.com/python-attrs/cattrs
[Conventional Commits]: https://www.conventionalcommits.org/en/v1.0.0/
[dlt]: https://github.com/dlt-hub/dlt
[dlt-filesystem]: https://github.com/dlt-contrib/dlt-filesystem
[PyPI]: https://pypi.org/
[uv]: https://docs.astral.sh/uv/
[Vale]: https://vale.sh/docs/install
[Vale releases]: https://github.com/errata-ai/vale/releases
