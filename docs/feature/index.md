(features)=

# Features

These pages describe the main features of omniload.

- [Data masking](mask/index.md) replaces sensitive column values using hash,
  redaction, format-preserving, numeric, or date algorithms.
- [Reshape transforms](transform/index.md) restructures nested documents with
  Python, jq, or Polars before loading.
- [Notifications](notify/index.md) sends a short report about each run to
  Slack, ntfy, email, GitHub, or any other Apprise target.

How each run reads and updates the destination is covered under
{ref}`Incremental loading <incremental-loading>` in Concepts.

```{toctree}
:maxdepth: 1
:hidden:
mask/index
transform/index
notify/index
```
