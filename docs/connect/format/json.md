(json)=

# JSON

`omniload` reads and writes [JSON] files through the shared filesystem
readers and the local `file://` destination.

## Installation

JSON support ships with the base install, so there is nothing extra to install:

```sh
pip install omniload
```

JSON is read with `meteorjson` using a whole-document parse. See
{ref}`file-format-routing` for how omniload chooses a reader per format.

## Where it works

JSON is available on every source that goes through the shared file readers:

- Local files: {ref}`file`
- Remote files: {ref}`s3`, {ref}`gcs`, {ref}`azure-storage`, {ref}`sftp`, ...
- HTTP and HTTPS URLs: {ref}`http`

Remote reads go through the source's own filesystem handle, so they reuse its
existing authentication without a separate JSON storage configuration. A file
is read as JSON when its extension is `.json` (optionally `.json.gz`), or when
an explicit `#json` {ref}`format hint <format-hint>` is appended. Compressed `.gz`
files are decompressed automatically.

Writing is available through the local `file://` destination, using a path that
ends in `.json` or carries the `#json` format hint. See {ref}`the file
destination <file-destination>` for the shared path grammar and options.

## Reading behavior

`.json` is a single JSON document:

- an object loads as one row;
- an array loads as one row per element;
- indentation and whitespace do not change the result.

A `.json` file that turns out to hold line-delimited records still loads,
because records are the fallback once the document does not parse as one value.
For a file that is always line-delimited, prefer {ref}`JSONL <jsonl>`. An empty
JSON file yields no rows.

## Examples

### Load a local JSON file into DuckDB

```sh
omniload ingest \
    --source-uri 'file://events/day.json' \
    --source-table 'events' \
    --dest-uri duckdb:///local.duckdb \
    --dest-table 'public.events'
```

### Load a JSON file from S3

Use `#json` if the object name does not end in `.json`.

```sh
omniload ingest \
    --source-uri 's3://' \
    --source-table 'my_bucket/events/day.data#json' \
    --dest-uri duckdb:///local.duckdb \
    --dest-table 'public.events'
```

### Write a table to a local JSON file

```sh
omniload ingest \
    --source-uri 'postgres://user:password@host:5432/db' \
    --source-table 'public.events' \
    --dest-uri 'file://export/events.json' \
    --dest-table 'public.events'
```

The writer emits one JSON array document, with one object per row, matching the
shape the reader expects.

## Extended-type handling

JSON has no native binary or decimal type. Nested maps and arrays are written as
JSON objects and arrays. Binary values are written as base64-encoded strings,
and decimals are written as text that keeps their scale rather than dropping it
through a float.

The staging format between source and writer also affects what the writer
receives; see {ref}`file-load-types` for the shared rules across file formats.

[JSON]: https://en.wikipedia.org/wiki/JSON
