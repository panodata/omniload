(change-data-capture)=

# Change data capture

Change data capture (CDC) makes the destination table equal to the source
table on every run. Rows new to the source are inserted, changed rows are
updated, and rows the source no longer holds are deleted, all matched on the
primary key. It keeps a replica in sync without the whole-table rewrite of
`replace`.

CDC is separate from {ref}`incremental loading <incremental-loading>`: every
run reads the source table in full, and a row missing from that read is treated
as deleted from the source. Select the mode with
`--incremental-strategy cdc`.

## Requirements

- **SQL database sources only.** Other sources can narrow what they read by
  themselves, for example to a default date window or to records after a cursor
  they keep, in a way omniload cannot see before reading, so `cdc` is rejected
  for them. That includes the filesystem family and the sources that manage
  their own read range.
- **A primary key.** A SQL table that declares one is used as it is; for any
  other table, name the key columns with `--primary-key` on every run. A run
  without either is rejected before the load; `--dry-run` does not check the
  key.
- **A destination that supports the strategy.** See
  {ref}`Destination support for upsert and CDC <loading-strategies-destinations>`.
- **A full read of the source.** CDC rejects `--incremental-key`,
  `--sql-limit`, `--yield-limit`, and `--interval-start` / `--interval-end` on
  a `query:` table that uses the `:interval_start` / `:interval_end`
  placeholders. A `query:` table must return all of its rows on every run: one
  carrying its own limit deletes the rows it leaves out.

## Example

The following example keeps the `my_schema.some_data` table in DuckDB in sync
with Postgres, matched on the `id` primary key.

```bash
omniload ingest \
    --source-uri 'postgresql://admin:admin@localhost:8837/web?sslmode=disable' \
    --source-table 'my_schema.some_data' \
    --dest-uri 'duckdb:///warehouse.duckdb' \
    --incremental-strategy cdc \
    --primary-key id
```

Let's assume you have the following source table:

| id | name | city   |
|----|------|--------|
| 1  | John | Berlin |
| 2  | Jane | Paris  |
| 3  | Jim  | Rome   |

### First ingestion

The first run ingests every row, so the destination matches the source:

| id | name | city   |
|----|------|--------|
| 1  | John | Berlin |
| 2  | Jane | Paris  |
| 3  | Jim  | Rome   |

### Second ingestion, changed, added, and deleted rows

John moved to Hamburg, Jane is unchanged, Jim was deleted, and Joe was added:

| id | name | city    |
|----|------|---------|
| 1  | John | Hamburg |
| 2  | Jane | Paris   |
| 4  | Joe  | Madrid  |

When you run the command again, CDC updates row `1`, deletes row `3`, inserts
row `4`, and leaves row `2` untouched:

| id | name | city    |
|----|------|---------|
| 1  | John | Hamburg |
| 2  | Jane | Paris   |
| 4  | Joe  | Madrid  |

The destination now equals the source again.

## Caveats

:::{caution}
- An empty source table is handled according to the SQL backend. With
  `pyarrow`, the default, and with `sqlalchemy` and `arrow_odbc`, a run that
  reads no rows loads nothing and deletes nothing, so the destination keeps the
  rows it had.
  With `connectorx`, the same run deletes every row in the destination. A
  `query:` table is always read with `sqlalchemy`, and `adbcbridge` is not
  verified.
- A destination table loaded earlier with `delete+insert` keeps its incremental
  key as a merge key, and a later `cdc` run then deletes only among the values
  of that key it has read. Add `--full-refresh` to the first `cdc` run into
  such a table.
- Masking a primary-key column with `--mask` changes the key rows are matched
  on. A mask that draws a fresh value per run deletes and inserts every row
  again on every run, and a mask that maps two keys to one value merges those
  rows.
:::
