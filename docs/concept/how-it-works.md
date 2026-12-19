(how-it-works)=

# How omniload works

An omniload run copies one selected source table into one destination table.
The CLI and the Python API describe that run with the same options: two URIs,
the table names, and optional loading behavior. omniload resolves the
connectors, validates the combination, and hands the actual extraction,
normalization, and loading to [dlt].

:::{mermaid}
flowchart LR
    S["source URI + table"] --> O["omniload request"]
    O --> X["source connector"]
    X --> D["dlt extract + normalize"]
    D --> L["load"]
    L --> T["destination URI + table"]
    O --> C["masks, reshape, validation"]
:::

## One request, two connectors

Every run starts with a source URI and a destination URI. The URI scheme
selects the connector:

- **SQL databases and warehouses** share the SQL source path. The scheme
  chooses the dialect and driver, while `--source-table` selects a table or a
  `query:` expression.
- **SaaS APIs and streams** have connectors that know their resources,
  authentication, and pagination. They expose their own table names and may
  manage their own incremental state.
- **Filesystems and formats** come from the filesystem family. The source URI
  identifies the storage service or local path; the table or path and optional
  URI fragment select files and reader hints.

Read {ref}`Source & destination URIs <source-destination-uris>` and
{ref}`Source & destination tables <source-destination-tables>` for the request
syntax, or browse the {ref}`connector catalog <connectors>` for the supported
schemes.

## What happens during a load

1. **Validate the request.** omniload resolves both connectors, checks the
   table names, SQL backend, loader format, masks, reshape, notifications, and
   destination capabilities. Invalid combinations fail before reading data,
   including under `--dry-run`.
2. **Extract.** The source connector yields rows or Arrow batches for the
   selected table. Masks and reshape transforms apply while the rows flow
   toward dlt; sources that manage their own incrementality apply their cursor
   or offset handling here.
3. **Normalize.** dlt infers the schema from the data, flattens nested values
   into columns or child tables as configured, and stages rows between
   extraction and loading. By default names use dlt's snake_case convention;
   `--schema-naming direct` keeps names closer to the source.
4. **Load.** dlt writes the selected rows using the resolved write disposition:
   `replace`, `append`, `merge`, `delete+insert`, `scd2`, `upsert`, or `cdc`.
   The destination connector owns the final target layout and any
   destination-specific parameters.
5. **Finish.** Successful runs may run source and destination follow-up work,
   such as acknowledging consumed stream messages or closing run-scoped
   resources. The Python API returns dlt's `LoadInfo`, or `None` for a dry run;
   failed jobs raise `IngestJobError`.

## Loading incrementally

Incremental behavior has two independent axes:

- **Row selection** decides which source rows a run reads. An `incremental_key`
  with an optional interval selects rows newer than the stored cursor, some
  sources manage their own cursor or offset, and `--filesystem-incremental`
  selects files by modification time.
- **Write strategy** decides how those rows update the destination. `replace`
  rebuilds the destination table, while `append`, `merge`, `delete+insert`,
  `scd2`, `upsert`, and `cdc` update it incrementally.

See {ref}`Incremental loading <incremental-loading>` for each strategy and the
{ref}`SQL backends <sql-backends>` page for how SQL rows are read.

## State and dry runs

By default omniload uses a temporary dlt pipeline directory and removes it
after the run, so retries and one-off invocations are stateless. Pass
`--pipelines-dir` to keep pipeline state between runs, for example for an
incremental cursor or `--filesystem-incremental`. Some destinations can restore
state from a temporary directory through dlt state sync; the
{ref}`filesystem sources <incremental-loading-filesystem>` section explains
when a persistent directory is required.

`--dry-run` (or `dry_run=True` in Python) performs the request and connector
checks without extracting or loading data. Use it to catch invalid options
before a scheduled or production run.

## CLI and Python API

The `omniload ingest` command translates flags into keyword arguments and calls
`run_ingest`. The API accepts the same values, including enum members or their
string names, and raises typed exceptions instead of exiting. See the
{ref}`Python API <python-api>` guide for an example and error handling.

[dlt]: https://github.com/dlt-hub/dlt
