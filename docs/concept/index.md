# Concepts

These pages explain the main concepts used by omniload.

- [Source & destination URIs](uri.md) identify a source or destination and
  include the connection details.
- [Source & destination tables](catalog.md) specify the source and destination
  tables. Names can include a schema, catalog, or dataset.
- [Incremental loading](incremental-loading.md) controls how each run updates
  the destination. Strategies include `replace`, `append`, `merge`,
  `delete+insert`, `scd2`, `upsert`, and `cdc`.
- [SQL backends](sql-backend.md) select how SQL source data is read: SQLAlchemy,
  PyArrow, ConnectorX, or adbcbridge over ODBC.

## Incremental loading

omniload supports incremental loading, which means you can choose to append, merge or delete+insert data into the destination table. Incremental loading allows you to ingest only the new rows from the source table into the destination table, which means that you don't have to ingest the entire table every time you run omniload.

Incremental loading requires various identifiers in the source table to understand what has changed when, so that the new rows can be ingested into the destination table. Read more in the {ref}`Incremental Loading <incremental-loading>` section.

```{toctree}
:maxdepth: 1
:hidden:
uri
catalog
incremental-loading
sql-backend
```
