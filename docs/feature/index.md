# Features

omniload brings the pieces of a production data pipeline together behind one
command-line tool and Python API. These pages cover its core features.

- [Data masking](mask/index.md) protects sensitive columns during ingestion
  with hash, redaction, format-preserving, numeric, and date algorithms.
- [Reshape transforms](transform/index.md) restructures nested documents with
  Python, jq, or Polars before they reach the destination.
- [Notifications](notify/index.md) sends a short run report to Slack, ntfy,
  email, GitHub, or any other Apprise target.

```{toctree}
:maxdepth: 1
:hidden:
mask/index
transform/index
notify/index
```
