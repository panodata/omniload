(omniload)=

# omniload

:::{div} sd-text-muted
Copy data between any source and any destination.
:::

omniload moves data from one place to another. Tell it where your data already
lives, such as a table in a database, an online service like Stripe, or a
folder of CSV files, and where you want a copy, such as a data warehouse,
another database, or a local DuckDB file. It reads the selected data and
writes it to the destination, so you can repeat the same transfer whenever
you need fresh data.

[![Patchwork of omniload connector grids for API, database, filesystem, stream, and format connectors](media/connector-patchwork.webp){.landing-hero}](connect/index.md)

## Why omniload

omniload is a polyglot data loader built on [dlt]. It turns a source URI, a
source table, and a destination URI into one repeatable load, from the command
line or from Python.

::::{grid} 1 2 2 3
:gutter: 3

:::{grid-item-card} One request, any connector
Address sources and destinations by URI. Databases, SaaS APIs, filesystems,
file formats, and streams all share the same ingest interface.
:::

:::{grid-item-card} CLI and Python API
Run `omniload ingest` from your shell, or call `run_ingest` with the same
options from your own application.
:::

:::{grid-item-card} Incremental by default when you need it
Select new rows with an incremental key and choose how each run updates the
destination: `replace`, `append`, `merge`, `delete+insert`, `scd2`, `upsert`,
or `cdc`.
:::

:::{grid-item-card} Transforms on the way
Mask sensitive columns, reshape nested documents, and send run reports to
your alerting targets without writing a pipeline.
:::

:::{grid-item-card} ETL in a box
Get connectors, incremental loading, transforms, and notifications in one
install and one container image, without assembling a pipeline stack.
:::
::::

## Get started

::::{grid} 1 2 2 3
:gutter: 3

:::{grid-item-card} Quickstart
:link: quickstart
:link-type: ref
Load public data into a local DuckDB database in a few minutes.
:::

:::{grid-item-card} Installation
:link: installation
:link-type: ref
Install the package or run it on demand with `uv`.
:::

:::{grid-item-card} Python API
:link: python-api
:link-type: ref
Embed the same ingestion in your own application with `run_ingest`.
:::
::::

## Explore the handbook

- {ref}`How omniload works <how-it-works>` and the other
  {ref}`concepts <concepts>` behind a load.
- The {ref}`connector catalog <connectors>` for every supported source,
  destination, filesystem, format, and stream transport.
- {ref}`Features <features>` such as {ref}`data masking <data-masking>`,
  {ref}`reshape transforms <reshape-transforms>`, and
  {ref}`notifications <notifications>`.
- {ref}`Tutorials <tutorials>` for complete tasks with a specific source and
  destination.
- The {ref}`CLI reference <commands>` and the {ref}`deployment guide <deploy>`.

## License and acknowledgements

The project is licensed under the MIT License, see the [LICENSE] file for
details. Some components are licensed under the Apache 2.0 license, see the
[NOTICE] file for details.

This project would not have been possible without the amazing work by the
authors and contributors to [SQLAlchemy], [dlt], and [ingestr], turtles all
the way down. Kudos.

```{toctree}
:caption: Handbook
:maxdepth: 1
:hidden:
start/index
concept/index
feature/index
connect/index
tutorials/index
commands/index
deploy/index
```

```{toctree}
:caption: Project
:maxdepth: 1
:hidden:
:glob:
contributing/index
decisions/*
changelog
contributors
backlog
```

[dlt]: https://github.com/dlt-hub/dlt
[ingestr]: https://bruin-data.github.io/ingestr/
[LICENSE]: https://github.com/panodata/omniload/blob/main/LICENSE
[NOTICE]: https://github.com/panodata/omniload/blob/main/NOTICE
[SQLAlchemy]: https://www.sqlalchemy.org/
