# Load data from Personio to DuckDB

Extract employees from Personio and store them in a local DuckDB database with
omniload. DuckDB runs with zero setup, so the destination needs no server.

## Prerequisites

- {ref}`Install omniload <installation>`.
- A Personio account with API access.
- Optionally, the [DuckDB CLI](https://duckdb.org/install/) to inspect the
  result.

## Configure the source

Create API credentials in Personio under **Settings → Integrations → API
Credentials**, and grant read access to the attributes you want to load.

```text
personio://?client_id=<YOUR_CLIENT_ID>&client_secret=<YOUR_CLIENT_SECRET>
```

Request the `employees` table with `--source-table`. The
{ref}`Personio connector <personio>` documents the other available resources.

## Configure the destination

`duckdb:///personio.duckdb` creates or opens `personio.duckdb` in the current
directory. `--dest-table 'dest.employees'` writes the table into the `dest`
schema.

## Run the ingestion

```shell
omniload ingest \
    --source-uri 'personio://?client_id=<YOUR_CLIENT_ID>&client_secret=<YOUR_CLIENT_SECRET>' \
    --source-table 'employees' \
    --dest-uri 'duckdb:///personio.duckdb' \
    --dest-table 'dest.employees'
```

## Verify the result

Open the database and query the loaded table:

```shell
duckdb personio.duckdb "select * from dest.employees"
```

You can also start an interactive session with `duckdb personio.duckdb`, list
tables with `.tables`, and run `select * from dest.employees;`.

## Next steps

- Read the {ref}`Personio connector <personio>` and {ref}`DuckDB connector
  <duckdb>` pages for all options and supported tables.
- Copy the same data to a warehouse by changing `--dest-uri` and
  `--dest-table`.
- Learn about {ref}`incremental loading <incremental-loading>` for scheduled
  runs.
