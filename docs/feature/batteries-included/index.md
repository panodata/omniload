# Batteries included

omniload is a polyglot data loader. It copies data between databases,
warehouses, SaaS APIs, message streams, filesystems, and file formats through
one CLI and Python API, without pipeline code or per-connector integration
work.

## Coverage

The [connector catalog](../../connect/index.md) currently lists 143 pages in
five groups: 130 adapter pages across four adapter groups, plus 13 format pages
in one orthogonal format group.

| Group | Pages | Examples |
|:------|------:|:---------|
| [API](../../connect/api/index.md) | 68 | Stripe, Salesforce, HubSpot, Shopify, Slack |
| [Database](../../connect/database/index.md) | 26 | BigQuery, CrateDB, DuckDB, PostgreSQL, Snowflake |
| [Filesystem](../../connect/filesystem/index.md) | 23 | S3, Google Cloud Storage, HDFS, local files, SFTP |
| [Stream](../../connect/stream/index.md) | 13 | Kafka, Kinesis, AMQP, MQTT, NATS |
| [Format](../../connect/format/index.md) | 13 | Avro, CSV, ORC, Parquet, XLSX, XML, YAML |

Adapters connect sources and destinations. Formats are orthogonal: the same
readers and writers work across the filesystem adapters, and omniload picks the
format from the file extension or an explicit format hint. See the
[Supported sources & destinations](../../connect/index.md) catalog for the full
matrix and each element's direction of support.

## Batteries across the pipeline

The bundled features reach beyond the connector list:

- **SQL backends.** Read SQL sources through SQLAlchemy, PyArrow, ConnectorX,
  or adbcbridge over ODBC. See [SQL backends](../../getting-started/sql-backends.md).
- **Incremental strategies.** Use `replace`, `append`, `merge`, `delete+insert`,
  `scd2`, `upsert`, or `cdc` with an incremental key, primary key, or full-table
  sync. See [Incremental loading](../incremental-loading/index.md).
- **Privacy and shaping.** Mask sensitive columns with `--mask` and reshape
  nested documents with `--reshape` using Python, jq, or Polars. See
  [Data masking](../data-masking/index.md) and
  [Reshape transforms](../reshape-transforms/index.md).
- **Run reporting.** Send the outcome of unattended runs to any
  [Apprise](https://github.com/caronc/apprise) target. See
  [Notifications](../notifications/index.md).
- **Two interfaces.** Run `omniload ingest` from the shell or call
  {ref}`run_ingest <python-api>` from Python with the same options and defaults.
  See the [Python API](../../getting-started/python-api.md).
- **Optional extras.** Install `omniload[full]` to add optional connector and
  feature dependencies in one step.

With the same URI grammar and options across every adapter, moving a pipeline
to a different source or destination usually takes one changed URI.
