# Concepts

omniload has a few simple concepts that you should understand before you start
using it.

- [Source & destination URIs](uri.md) identify a source or destination and
  carry its connection details in one string.
- [Source & destination tables](catalog.md) name where rows come from and
  where they land, with optional schema, catalog, or dataset qualification.
- [Incremental loading](incremental-loading.md) controls how each run updates
  the destination with the `replace`, `append`, `merge`, `delete+insert`,
  `scd2`, `upsert`, and `cdc` strategies.
- [SQL backends](sql-backend.md) choose how SQL source rows reach the pipeline:
  SQLAlchemy, PyArrow, ConnectorX, or adbcbridge over ODBC.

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
