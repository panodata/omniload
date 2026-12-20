(tutorials)=

# Tutorials

Step-by-step recipes that connect a specific source to a destination. For a
first run without credentials, start with the {ref}`Quickstart <quickstart>`.

- [Load a local table into DuckDB](load-sqlite-duckdb.md): load a SQLite table
  into DuckDB, change a row, and run the same `merge` ingestion again.
- [Load data from Amazon Kinesis to Google BigQuery](load-kinesis-bigquery.md):
  read a Kinesis stream and load it into BigQuery.
- [Load data from Personio to DuckDB](load-personio-duckdb.md): extract
  Personio employees into a local DuckDB database.
- [Load data from Stripe to PostgreSQL](load-stripe-postgres.md): load Stripe
  events into a PostgreSQL table.

```{toctree}
:maxdepth: 1
:hidden:
load-sqlite-duckdb
load-kinesis-bigquery
load-personio-duckdb
load-stripe-postgres
```
