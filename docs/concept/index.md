(concepts)=

# Concepts

These pages explain how omniload models a load and how the options on each run
affect it.

- [How omniload works](how-it-works.md) follows a request from the source
  connector through dlt to the destination, including validation, transforms,
  state, and dry runs.
- [Connector and ecosystem taxonomy](taxonomy.md) defines connector categories
  and related ecosystem topics, and maps them to the connector catalog.
- [Source & destination URIs](uris.md) identify a source or destination and
  carry its connection details.
- [Source & destination tables](tables.md) specify the source and destination
  tables, including schema, catalog, or dataset qualification.
- [Loading strategies](loading-strategies.md) compares the two ways to keep a
  destination table up to date: incremental loading and change data capture
  (CDC).
- [Incremental loading](incremental-loading.md) reads changed source rows with
  `incremental_key` and writes them with `replace`, `append`, `merge`,
  `delete+insert`, `scd2`, or `upsert`. Filesystem-family sources can select
  new files by modification time.
- [Change data capture](change-data-capture.md) makes a destination table equal
  to a SQL source table on every run, including deletions, matched on the
  primary key.
- [SQL backends](sql-backends.md) select how SQL source data is read:
  SQLAlchemy, PyArrow, ConnectorX, or adbcbridge and arrow-odbc over ODBC.

## Loading data

Incremental loading and change data capture (CDC) answer different needs.
Incremental loading narrows what a run reads with `--incremental-key` and
chooses how to write those rows; CDC reads a SQL table in full and makes the
destination equal to it, deletions included. Start with the
{ref}`loading strategies <loading-strategies>` overview to choose between them.

```{toctree}
:maxdepth: 1
:hidden:
how-it-works
taxonomy
uris
tables
loading-strategies
incremental-loading
change-data-capture
sql-backends
```
