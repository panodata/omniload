(adapters)=
(sources-and-destinations)=

# Supported sources, targets & formats

omniload is built around three kinds of pipeline elements. Browse each catalog
to find the connector or format you need:

- {ref}`Sources <source-index>` read data from databases, platforms, streams, and
  filesystems.
- {ref}`Targets <target-index>` write data to databases, warehouses, object
  storage, and local files. Targets are also known as destinations.
- {ref}`File formats <format-index>` describe how filesystem connectors read and
  write structured files.

Connectors that work as both a source and a target have a single page under
{ref}`Sources <source-index>`. The {ref}`target catalog <target-index>` links to
that page, so every connector stays discoverable from both directions.

Feel free to [create an issue][Issues] if you'd like to see support for another
source, target, or format.

```{toctree}
:maxdepth: 1
:hidden:

../source/index
../target/index
../format/index
```


[Issues]: https://github.com/panodata/omniload/issues
