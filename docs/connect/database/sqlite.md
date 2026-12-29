(sqlite)=

# SQLite

SQLite is a C-language library that implements a small, fast, self-contained,
high-reliability, full-featured SQL database engine.

omniload supports SQLite as a source and a destination.

## URI format

The URI format for SQLite is as follows:

```text
sqlite:///<database-file>
```

URI parameters:

- `database-file`: the path to the SQLite database file.

The same URI structure can be used both for sources and destinations. See the
[SQLite SQLAlchemy dialect][sqlite-sqlalchemy] for details.

:::{note}
As a destination, SQLite stores a decimal with a fraction, or an integer beyond 64 bits,
as a floating-point number of about 15 digits. To keep all digits, load the column as
text into a new table, for example with `--columns "amount:text"`. If the table exists,
add `--full-refresh`.
:::

## Remote source files

An SQLite source file that lives in {ref}`Amazon S3 <s3>`, {ref}`Cloudflare R2 <r2>`,
{ref}`Azure Blob Storage <azure-storage>`, or
{ref}`Google Cloud Storage <gcs>` is addressed by its object URI,
with the storage credentials as query parameters:

```bash
omniload ingest \
  --source-uri 's3://analytics/snapshots/events.sqlite?access_key_id=ACCESS&secret_access_key=SECRET' \
  --source-table 'main.events' \
  --dest-uri 'duckdb:///local.duckdb' \
  --dest-table 'raw.events'
```

Percent-encode every query value that contains reserved characters such as `+`,
`/`, `=`, `&`, or `?`.

The object is staged locally for the duration of the run, so remote databases
are sources only. See {ref}`database-files` for the whole contract.

[sqlite-sqlalchemy]: https://docs.sqlalchemy.org/en/20/dialects/sqlite.html
