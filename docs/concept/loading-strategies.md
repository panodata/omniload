(loading-strategies)=

# Loading strategies

Every `omniload ingest` run reads a source table and writes the result to a
destination table. Two groups of options shape that transfer:

- `--incremental-strategy` selects how each run writes to the destination:
  `replace`, `append`, `merge`, `delete+insert`, `scd2`, `upsert`, or `cdc`.
- `--incremental-key` and the interval options narrow what an incremental
  strategy reads.

omniload supports two main ways to keep a destination up to date:
{ref}`incremental loading <incremental-loading>` and
{ref}`change data capture (CDC) <change-data-capture>`. They differ in what a
run reads and whether rows missing from the source are removed from the
destination.

## Incremental loading

Incremental loading uses an `incremental_key` to read only the rows that
changed since the previous run. The write strategy controls how those rows
meet the rows already in the destination: `replace` reloads the destination
table, `append` adds rows, `merge`, `delete+insert`, and `upsert` match rows on
a key, and `scd2` keeps a history of changes. Without an incremental key, a
strategy reads the whole table or lets the source manage its own cursor.
Sources that manage their own read range, such as most SaaS and streaming
connectors, apply their own cursor, while filesystem-family sources offer
`--filesystem-incremental` to select new or modified files by modification
time.

Loading only changed rows cannot detect rows that disappeared from the source,
so their existing destination rows remain. Use CDC when deletions must reach
the destination. `scd2` is the exception: it reads the whole table on every run
and also closes the records of deleted rows.

See {ref}`Incremental loading <incremental-loading>` for the settings and each
strategy's behaviour.

## Change data capture

Change data capture (CDC) makes the destination table equal to the source
table on every run. New rows are inserted, changed rows are updated, and rows
absent from the source are deleted, all matched on the primary key. Every run
reads the whole source table, so CDC rejects `--incremental-key`, `--sql-limit`,
`--yield-limit`, and interval options on `query:` tables that use the
placeholders. It accepts SQL database sources only and requires a primary key.

Unlike `replace`, CDC does not rewrite the whole destination table on every
run: it inserts, updates, and deletes the records needed to match the source.

See {ref}`Change data capture <change-data-capture>` for the requirements,
example, and caveats.

## Choosing a mode

| Need | Use |
|---|---|
| Update the destination from rows changed since the previous run | Incremental loading with `--incremental-key` and `merge`, `delete+insert`, or `upsert` |
| Keep previous versions of changed rows | `append` or `scd2` |
| Mirror a SQL source exactly, including deletions | {ref}`CDC <change-data-capture>`, or `replace` when rewriting the whole destination table is acceptable |
| Load only new or modified files from a filesystem source | `--filesystem-incremental` |

Without `--incremental-strategy`, ordinary sources use `replace`,
filesystem-family sources use `append`, and sources that manage their own
read range keep their own per-resource disposition. See the
[ingest command reference](../commands/ingest.md) for the options.

(loading-strategies-destinations)=

## Destination support for upsert and CDC

Which destinations support `upsert` and `cdc` is up to dlt. With dlt 1.31,
both work on BigQuery, Databricks, DuckDB 1.4 or later, MotherDuck, Microsoft
SQL Server, Postgres, Snowflake, Athena with Iceberg tables, and Delta Lake
(`file+delta://`, `s3+delta://` and the other `+delta` destinations).
ClickHouse, CrateDB, Redshift, Synapse, Turso, MongoDB, the bucket destinations
(`s3://`, `gs://`, `az://` and the like), and the destinations written through
SQLAlchemy, such as MySQL and SQLite, support neither. omniload rejects either
strategy before loading, `--dry-run` included, on a destination that has no
such strategy for the table.

On Delta Lake destinations, `merge` uses the `upsert` strategy; `delete+insert`
and `scd2` are not supported and are rejected before loading. `delete+insert`
is also rejected on MongoDB, plain object-storage destinations (`s3://`,
`gs://`, `az://`, `abfss://`, `adls://`), and `file://` or `csv://` destinations,
where dlt has no `delete-insert` merge strategy for the table. Use `merge`
where the destination supports it, or `replace` or `append`. Plain object-storage
destinations have no merge strategy at all, so `merge` is rejected there too,
except with `--full-refresh` or for a source that ignores the option.
