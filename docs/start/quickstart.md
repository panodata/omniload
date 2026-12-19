(quickstart)=

# Quickstart

This walkthrough loads public Chess.com player profiles into a local DuckDB
database. It needs no accounts or credentials, so you can see a complete run
before configuring your own connectors.

## Before you begin

1. {ref}`Install omniload <installation>`.
2. Optionally install the [DuckDB CLI](https://duckdb.org/install/) to inspect
   the result from your shell.

## Run an ingestion

Ask omniload to read the `profiles` table for two players from the Chess.com
API and write it to `raw.profiles` in `./chess.duckdb`:

```shell
omniload ingest \
    --source-uri 'chess://?players=awryaw,albertojgomez' \
    --source-table 'profiles' \
    --dest-uri 'duckdb:///./chess.duckdb' \
    --dest-table 'raw.profiles'
```

The run uses the {ref}`Chess.com connector <chess>` as the source and
{ref}`DuckDB <duckdb>` as the destination. The source URI carries the
connection details, `--source-table` selects the resource to read, and
`--dest-uri` plus `--dest-table` choose where the rows land.

## Inspect the result

Query the loaded table with DuckDB:

```shell
duckdb ./chess.duckdb "select * from raw.profiles"
```

Or explore it in the DuckDB UI:

```shell
duckdb -ui ./chess.duckdb
```

## Copy between databases

The same shape works for databases and warehouses. This command copies
`public.some_data` from PostgreSQL to BigQuery:

```shell
omniload ingest \
    --source-uri 'postgresql://admin:admin@localhost:8837/web?sslmode=disable' \
    --source-table 'public.some_data' \
    --dest-uri 'bigquery://<your-project-name>?credentials_path=/path/to/service/account.json' \
    --dest-table 'omniload.some_data'
```

Add `--dry-run` to validate the request and print the plan without moving
data.

## Next steps

- Understand the request and the pipeline in {ref}`How omniload works
  <how-it-works>`.
- Learn how {ref}`source and destination URIs <source-destination-uris>` and
  {ref}`table names <source-destination-tables>` are parsed.
- Choose a write strategy in {ref}`Incremental loading <incremental-loading>`.
- Use the same options from Python with the {ref}`Python API <python-api>`.
- Find your source or destination in the {ref}`connector catalog
  <connectors>`.
