(example-uris-command)=

# `omniload example-uris`

`omniload example-uris` prints example connection URIs for common SQL
databases, along with links to the upstream URI documentation. Use it as a
quick reminder when you are configuring `--source-uri` or `--dest-uri`.

```shell
omniload example-uris
```

The output also lists the URI scheme for streaming sources such as
{ref}`mq-bridge <mq-bridge>`.

For the full connector catalog and connector-specific parameters, see
{ref}`Connectors <connectors>`.
