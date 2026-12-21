# Load a local table into DuckDB

Load a SQLite table into DuckDB, change a row, and run the same `merge`
ingestion again. This tutorial runs locally without credentials and shows how a
repeatable load updates a destination table.

## Prerequisites

- {ref}`Install omniload <installation>`.
- The `sqlite3` command-line tool, included with macOS and most Linux
  distributions.
- Optionally, the [DuckDB CLI](https://duckdb.org/install/) to inspect the
  result from your shell.

## Create a local source table

Create `app.sqlite` with a `customers` table:

```shell
sqlite3 app.sqlite <<'SQL'
CREATE TABLE customers (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

INSERT INTO customers (id, name, updated_at) VALUES
    (1, 'Ada', '2026-12-01T09:00:00'),
    (2, 'Grace', '2026-12-01T09:00:00');
SQL
```

`id` identifies each customer, and `updated_at` records when the row last
changed. Because SQLite stores `updated_at` as `TEXT`, the incremental cursor
compares strings: keep one ISO 8601 format in the column, since a timestamp
written in another format can sort below the stored cursor and be skipped.

## Run the first ingestion

Load the `customers` table into `raw.customers` in `warehouse.duckdb`, merging
rows by `id` and reading only rows with a newer `updated_at` than the previous
run:

```shell
omniload ingest \
    --source-uri 'sqlite:///app.sqlite' \
    --source-table 'customers' \
    --dest-uri 'duckdb:///warehouse.duckdb' \
    --dest-table 'raw.customers' \
    --incremental-strategy merge \
    --incremental-key updated_at \
    --primary-key id
```

The {ref}`SQLite connector <sqlite>` reads the local database, and the
{ref}`DuckDB connector <duckdb>` creates `warehouse.duckdb` in the current
directory. The run loads both rows into `raw.customers`.

## Inspect the result

Query the loaded table with DuckDB:

```shell
duckdb warehouse.duckdb "select * from raw.customers order by id"
```

| id | name  | updated_at          |
|----|-------|---------------------|
| 1  | Ada   | 2026-12-01T09:00:00 |
| 2  | Grace | 2026-12-01T09:00:00 |

## Change a row and run again

Change Ada's name and advance her `updated_at`, then add another customer:

```shell
sqlite3 app.sqlite <<'SQL'
UPDATE customers
SET name = 'Ada Lovelace', updated_at = '2026-12-02T09:00:00'
WHERE id = 1;

INSERT INTO customers (id, name, updated_at)
VALUES (3, 'Linus', '2026-12-02T09:00:00');
SQL
```

Run the same ingestion command again:

```shell
omniload ingest \
    --source-uri 'sqlite:///app.sqlite' \
    --source-table 'customers' \
    --dest-uri 'duckdb:///warehouse.duckdb' \
    --dest-table 'raw.customers' \
    --incremental-strategy merge \
    --incremental-key updated_at \
    --primary-key id
```

The second run reads only the rows whose `updated_at` is later than the latest
value already loaded, then merges them on `id`. Customer 1 is updated in place,
customer 3 is inserted, and customer 2 remains unchanged. Inspect the table
again:

```shell
duckdb warehouse.duckdb "select * from raw.customers order by id"
```

| id | name         | updated_at          |
|----|--------------|---------------------|
| 1  | Ada Lovelace | 2026-12-02T09:00:00 |
| 2  | Grace        | 2026-12-01T09:00:00 |
| 3  | Linus        | 2026-12-02T09:00:00 |

The destination still has three rows instead of duplicated history. Running
the same command a third time without changing the source loads no new rows:
the table stays at three rows, no new load is recorded in `raw._dlt_loads`, and
omniload still reports a successful finish. Omitting `--incremental-key` also
works: `merge` then reads the whole source table on every run and updates or
inserts rows by `--primary-key`.

:::{note}
From the second run on, dlt may log a warning that the restored state contains
the same `dataset_name` (`raw`) as the current run. This is harmless; omniload
continues with the current dataset.
:::

## Next steps

- Read the {ref}`SQLite connector <sqlite>` and {ref}`DuckDB connector <duckdb>`
  pages for all options and supported tables.
- Learn about {ref}`incremental loading <incremental-loading>` and the other
  {ref}`loading strategies <loading-strategies>`.
- Use {ref}`change data capture <change-data-capture>` when rows deleted from
  the source must disappear from the destination too.
