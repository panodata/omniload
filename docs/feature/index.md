# Features

omniload brings the pieces of a production data pipeline together behind one
CLI and Python API. These pages cover its core features.

- [Incremental loading](incremental-loading/index.md) copies only new rows and
  supports the `replace`, `append`, `merge`, `delete+insert`, `scd2`, `upsert`,
  and `cdc` strategies.
- [Data masking](data-masking/index.md) protects sensitive columns during
  ingestion with hash, redaction, format-preserving, numeric, and date
  algorithms.
- [Reshape transforms](reshape-transforms/index.md) restructures nested
  documents with Python, jq, or Polars before they reach the destination.
- [Notifications](notifications/index.md) sends a short run report to Slack,
  ntfy, email, GitHub, or any other Apprise target.
- [Batteries included](batteries-included/index.md) covers the broad set of
  adapters and file formats omniload ships with.

```{toctree}
:maxdepth: 1
:hidden:
incremental-loading/index
data-masking/index
reshape-transforms/index
notifications/index
batteries-included/index
```
