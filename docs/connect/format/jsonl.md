(jsonl)=

# JSONL

`omniload` reads and writes [JSONL] files (newline-delimited JSON) through the
shared filesystem readers and the local `file://` destination.

## Installation

JSONL support ships with the base install, so there is nothing extra to install:

```sh
pip install omniload
```

JSONL is read through the built-in filesystem readers. See
{ref}`file-format-routing` for how omniload chooses a reader per format.

## Where it works

JSONL is available on every source that goes through the shared file readers:

- Local files: {ref}`file`
- Remote files: {ref}`s3`, {ref}`gcs`, {ref}`azure-storage`, {ref}`sftp`, ...
- HTTP and HTTPS URLs: {ref}`http`

Remote reads go through the source's own filesystem handle, so they reuse its
existing authentication without a separate JSONL storage configuration. A file
is read as JSONL when its extension is `.jsonl` (optionally `.jsonl.gz`), or
when an explicit `#jsonl` {ref}`format hint <format-hint>` is appended.
Compressed `.gz` files are decompressed automatically.

Writing is available through the local `file://` destination, using a path that
ends in `.jsonl` or carries the `#jsonl` format hint. See {ref}`the file
destination <file-destination>` for the shared path grammar and options.

## Reading behavior

`.jsonl` is always read as one JSON record per line, independent of the total
file length. Each line holds one JSON record. An empty JSONL file yields no rows.

The JSONL reader is stricter than the `.json` fallback: a blank line, including
a trailing one at the end of the file, fails the whole load, as do a UTF-8 BOM
and a malformed line. Files must be UTF-8; a file in another encoding fails with
a decode error. Within a record, an object or array loads as one JSON column
(DuckDB type `JSON`), not as flattened child columns or tables; an array of
scalars such as `[1, 2, 3]` loads into one column named `value`.

## Examples

### Load a local JSONL file into DuckDB

```sh
omniload ingest \
    --source-uri 'file://events/day.jsonl' \
    --source-table 'events' \
    --dest-uri duckdb:///local.duckdb \
    --dest-table 'public.events'
```

### Load a JSONL file from S3

Use `#jsonl` if the object name does not end in `.jsonl`.

```sh
omniload ingest \
    --source-uri 's3://' \
    --source-table 'my_bucket/events/day.data#jsonl' \
    --dest-uri duckdb:///local.duckdb \
    --dest-table 'public.events'
```

### Write a table to a local JSONL file

```sh
omniload ingest \
    --source-uri 'postgres://user:password@host:5432/db' \
    --source-table 'public.events' \
    --dest-uri 'file://export/events.jsonl' \
    --dest-table 'public.events'
```

The writer emits one JSON record per line, matching the shape the reader
expects.

## Extended-type handling

JSON has no native binary or decimal type. When the source delivers nested maps
and arrays as nested values, they are written as JSON objects and arrays;
through the default `pyarrow` SQL backend, some source types such as PostgreSQL
`jsonb` and `text[]` arrive as strings and are written as escaped JSON strings
instead. Use `--sql-backend sqlalchemy` when the source values should stay
structured. Binary values are written as base64-encoded strings, and decimals
are written as text that keeps their scale rather than dropping it through a
float.

The staging format between source and writer also affects what the writer
receives; see {ref}`file-load-types` for the shared rules across file formats.

[JSONL]: https://jsonlines.org/
