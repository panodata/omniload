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

omniload provides the loading strategies built on [dlt]:
{ref}`incremental loading <incremental-loading>`, which updates a destination
from new or changed rows, and {ref}`change data capture (CDC)
<change-data-capture>`, which mirrors a SQL source table including deletions.
See {ref}`Loading strategies <loading-strategies>` to choose between them.

[![Patchwork of omniload connector grids for API, database, filesystem, stream, and format connectors](media/connector-patchwork.webp){.landing-hero}](connect/index.md)

## Why omniload

omniload is a polyglot data loader built on [dlt]. It turns a source URI, a
source table, and a destination URI into one repeatable load, from the command
line or from Python.

omniload provides the loading strategies built on [dlt]:
{ref}`incremental loading <incremental-loading>`, which updates a destination
from new or changed rows, and {ref}`change data capture (CDC)
<change-data-capture>`, which mirrors a SQL source table including deletions.
See {ref}`Loading strategies <loading-strategies>` to choose between them.

::::{grid} 1 2 2 3
:gutter: 3

:::{grid-item-card} ETL in a box
Get connectors, incremental loading, transforms, and notifications in one
install with `omniload[full]` and in one container image, without assembling a
pipeline stack.
:::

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
destination: `replace`, `append`, `merge`, `delete+insert`, `scd2`, or `upsert`.
Or mirror a SQL source table, including deletions, with `cdc`.
:::

:::{grid-item-card} Transforms on the way
Mask sensitive columns, reshape nested documents, and send run reports to
your alerting targets without writing a pipeline.
:::
::::

## Batteries included

omniload connects databases, warehouses, SaaS APIs, message streams,
filesystems, and file formats through one interface.

The [connector catalog](connect/index.md) lists more than 100 connectors and
formats in five groups:

| Group | Examples |
|:------|:---------|
| [API](connect/api/index.md) | Stripe, Salesforce, HubSpot, Shopify, Slack |
| [Database](connect/database/index.md) | BigQuery, CrateDB, DuckDB, PostgreSQL, Snowflake |
| [Filesystem](connect/filesystem/index.md) | S3, Google Cloud Storage, HDFS, local files, SFTP |
| [Stream](connect/stream/index.md) | Kafka, Kinesis, AMQP, MQTT, NATS |
| [Format](connect/format/index.md) | Avro, CSV, ORC, Parquet, XLSX, XML, YAML |

Adapters connect to sources and destinations. Formats are separate: the
general-purpose filesystem and object-storage adapters share one set of readers
and can read every format, while writing is available for some filesystems and
formats. Delta Lake is an open table format with its own reader and writer.
omniload chooses the format from the file extension or an explicit format hint.
See the [Connectors](connect/index.md) page for the full list.

omniload also includes these features:

- **SQL backends.** Read SQL sources with SQLAlchemy, PyArrow, ConnectorX, or
  adbcbridge over ODBC. See [SQL backends](concept/sql-backends.md).
- **Incremental loading.** Update the destination with `replace`, `append`,
  `merge`, `delete+insert`, `scd2`, or `upsert`. See
  [Incremental loading](concept/incremental-loading.md).
- **Change data capture.** Mirror a SQL source table exactly, including
  deletions, with `cdc`. See
  [Change data capture](concept/change-data-capture.md).
- **Data masking and reshaping.** Mask sensitive columns with `--mask`. Reshape
  documents with `--reshape` using Python, jq, or Polars. See
  [Data masking](feature/mask/index.md) and
  [Reshape transforms](feature/transform/index.md).
- **Notifications.** Send a short report about each run to an
  [Apprise](https://github.com/caronc/apprise) target. See
  [Notifications](feature/notify/index.md).
- **CLI and Python API.** Run `omniload ingest` from the shell or call
  `run_ingest` from Python with the same options and defaults. See the
  [Python API](start/python-api.md).
- **Optional dependencies.** Install `omniload[full]` to add optional connector
  and feature dependencies.

Every source and destination is addressed by a URI, so switching to another one
mostly means changing the URI and the table name.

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
:caption: Start
:maxdepth: 1
:hidden:
start/index
install/index
concept/index
feature/index
tutorials/index
```

```{toctree}
:caption: Handbook
:maxdepth: 1
:hidden:
connect/index
commands/index
deploy/index
```

```{toctree}
:caption: Project
:maxdepth: 1
:hidden:
:glob:
contribute/index
decisions/*
changelog
contributors
backlog
```

```{toctree}
:caption: ADR
:maxdepth: 1
:hidden:
:glob:
decisions/*
```

[dlt]: https://github.com/dlt-hub/dlt
[ingestr]: https://bruin-data.github.io/ingestr/
[LICENSE]: https://github.com/panodata/omniload/blob/main/LICENSE
[NOTICE]: https://github.com/panodata/omniload/blob/main/NOTICE
[SQLAlchemy]: https://www.sqlalchemy.org/
