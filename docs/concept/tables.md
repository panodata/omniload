(source-destination-tables)=

# Source & destination tables

The source and destination tables are the tables from the source and destination databases, respectively. The source table is the table from where you want to ingest the data from, and the destination table is the table where you want to store the data.

omniload uses the `--source-table` and `--dest-table` flags to specify the source and destination tables, respectively. The `--dest-table` is optional, if you don't specify it, omniload will use the same table name as the source table.

Qualified SQL names are parsed from the right: the last component is the table, the component before it is the schema or dataset, and an optional third component is the catalog, database, or project. Quote an individual identifier with square brackets, double quotes, or backticks when it contains a dot. For example, `[dbo].[my.table]` selects the table `my.table` in the `dbo` schema. Quote each component separately; a whole-path spelling such as `` `project.dataset.table` `` is not accepted.

SQL sources accept `schema.table`. Select their catalog or database in `--source-uri`. Destinations can additionally route a three-component name when their dlt configuration exposes the catalog:

| Destination | Three-component form | Catalog routing |
|---|---|---|
| Athena | `catalog.schema.table` | `aws_data_catalog` |
| BigQuery | `project.dataset.table` | `project_id` |
| Databricks | `catalog.schema.table` | Databricks credentials |
| MotherDuck | `database.schema.table` | MotherDuck credentials |
| MSSQL, Postgres, Redshift, Snowflake, Synapse | `database.schema.table` | Database selected by the connection URI |
| Trino | `catalog.schema.table` | First path component of the connection URI |

The catalog in `--dest-table` takes precedence over the corresponding value in `--dest-uri`. DuckDB and CrateDB remain two-level destinations. MySQL uses `database.table`, ClickHouse uses `database.table`, and SQLite uses `schema.table` with `main` as the default schema. Elasticsearch indexes are opaque, so dots in those names are preserved rather than treated as qualification. MongoDB destination names use `database.collection`; only the first dot separates the database, and the collection portion is then normalized by dlt, so `mydb.audit.2026` becomes `audit_2026`. MongoDB requires an explicit `--dest-table`, because its name selects a database as well as a collection and could otherwise overwrite the source on the same server.

A defaulted `--dest-table` carries the source's spelling, which a destination that splits on dots would read as its own components. So a name of three or more components only defaults through to a destination whose names are opaque; a qualifying destination asks for `--dest-table` explicitly rather than choosing a schema the source never named. A dot inside a quoted identifier does not count towards that, so `public."order.items"` still defaults. MongoDB always asks for `--dest-table` explicitly for the same reason.
