# Concepts

These pages explain the main concepts used by omniload.

- [Source & destination URIs](uris.md){#source-destination-uris} identify a source
  or destination and include the connection details.
- [Source & destination tables](tables.md){#source-destination-tables} specify
  the source and destination tables. Names can include a schema, catalog, or
  dataset.
- [Incremental loading](incremental-loading.md) controls which source rows are
  read and how each run writes to the destination. `incremental_key` selects
  only new rows; write strategies include `replace`, `append`, `merge`,
  `delete+insert`, `scd2`, `upsert`, and `cdc`.
- [SQL backends](sql-backends.md) select how SQL source data is read: SQLAlchemy,
  PyArrow, ConnectorX, or adbcbridge and arrow-odbc over ODBC.

## Incremental loading

Incremental loading uses an `incremental_key` to ingest only the rows that
changed since the previous run, so you do not have to read and ingest the
entire source table every time.

Separately, the write strategy controls how each run updates the destination:
`replace` reloads the destination table from the source without requiring an
incremental key, while `append`, `merge`, `delete+insert`, `scd2`, `upsert`,
and `cdc` update the destination incrementally.

Incremental loading requires identifiers in the source table to understand what
has changed when, so that new rows can be ingested into the destination table.
Read more in the {ref}`Incremental Loading <incremental-loading>` section.

```{toctree}
:maxdepth: 1
:hidden:
uris
tables
incremental-loading
sql-backends
```
