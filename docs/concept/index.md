(concepts)=

# Concepts

These pages explain how omniload models a load and how the options on each run
affect it.

- [How omniload works](how-it-works.md) follows a request from the source
  connector through dlt to the destination, including validation, transforms,
  state, and dry runs.
- [Source & destination URIs](uris.md) identify a source or destination and
  carry its connection details.
- [Source & destination tables](tables.md) specify the source and destination
  tables, including schema, catalog, or dataset qualification.
- [Incremental loading](incremental-loading.md) covers row selection and write
  strategies: `replace`, `append`, `merge`, `delete+insert`, `scd2`, `upsert`,
  and `cdc`.
- [SQL backends](sql-backends.md) select how SQL source data is read:
  SQLAlchemy, PyArrow, ConnectorX, or adbcbridge and arrow-odbc over ODBC.

```{toctree}
:maxdepth: 1
:hidden:
how-it-works
uris
tables
incremental-loading
sql-backends
```
