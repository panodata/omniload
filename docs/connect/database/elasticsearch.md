(elasticsearch)=

# Elasticsearch
[Elasticsearch](https://www.elastic.co/elasticsearch) is a distributed, RESTful search and analytics engine designed for fast and scalable data retrieval.

omniload supports Elasticsearch as both a source and destination.

## URI format
The URI format for Elasticsearch is as follows:

```text
elasticsearch://username:password@host:port?secure=<secure>&verify_certs=<verify_certs>
```

URI parameters:
- `username`: The username used to authenticate with Elasticsearch (optional).
- `password`: The password associated with the specified username (optional).
- `host`: The host address of the Elasticsearch server. Bracket an IPv6 literal,
  for example `elasticsearch://[2001:db8::1]:9200?secure=false`.
- `port`: The port number used by the Elasticsearch server (default: 9200).
- `secure`: Enables HTTPS when set to true. By default, it is true. Set to false for HTTP connections,
  which send the username and password unencrypted.
- `verify_certs`: Verifies TLS certificates when set to true. By default, it is true. Only used for sources.

`secure` and `verify_certs` accept `true`, `1` or `yes`, and `false`, `0` or `no`, in upper or lower case.
omniload refuses any other value, `on`, `off` and an empty one included, before it connects.
A destination does not read `verify_certs`, so it does not check its value either.

The same URI structure can be used both for sources and destinations.

## Using Elasticsearch as a source

### Source Table

`<index-name>`: Fetches all available documents from the specified index.

```bash
omniload ingest \
    --source-uri "elasticsearch://elastic:changeme@localhost:9200?secure=false&verify_certs=false" \
    --source-table 'test-index' \
    --dest-uri "duckdb:///users.duckdb" \
    --dest-table 'dest.users_detail'
```

This command retrieves all documents from the test-index in Elasticsearch and copy them to the dest.users_detail table in DuckDB.

<img alt="ingestion_elasticsearch_img" src="../../media/ingestion_elasticsearch_img.png" />

## Using Elasticsearch as a destination

Elasticsearch can be used as a destination to load data from various sources. The `--dest-table` option specifies the index name where data will be loaded.

### Write dispositions

The destination honours the write disposition of the loaded resource:

- `append` adds documents to the index, creating it if it does not exist. Sources in the filesystem family default to `append`, so repeated runs add another copy of the data.
- `replace` deletes the index once per load package and then loads the data. Pass `--incremental-strategy replace` to clear the index:

```bash
omniload ingest \
  --source-uri "file:///path/to/data.csv" \
  --source-table "data" \
  --dest-uri "elasticsearch://localhost:9200?secure=false" \
  --dest-table "myindex" \
  --incremental-strategy replace
```

`merge` and `delete+insert` are not supported for this destination yet; omniload refuses them before loading. This also covers sources that set a merge disposition on their own resources and ignore `--incremental-strategy`, such as many SaaS tables (for example Shopify and most HubSpot resources); those tables cannot load into Elasticsearch until merge support is added. `--full-refresh` is refused as well, because the destination cannot drop the index itself; use `--incremental-strategy replace` instead to reload an index from scratch.

### Elasticsearch Cloud (with authentication)

```bash
omniload ingest \
  --source-uri "postgres://user:pass@localhost:5432/mydb" \
  --source-table "public.users" \
  --dest-uri "elasticsearch://username:password@cluster.cloud.es.io:443" \
  --dest-table "users_index"
```

:::{note}
Cloud Elasticsearch instances typically use HTTPS (port 443). The `secure` parameter defaults to `true`, so HTTPS is used automatically.
:::

### Local Elasticsearch with authentication

```bash
omniload ingest \
  --source-uri "file:///path/to/data.csv" \
  --source-table "data" \
  --dest-uri "elasticsearch://elastic:changeme@localhost:9200?secure=false" \
  --dest-table "myindex" \
  --incremental-strategy replace
```

### Local Elasticsearch without authentication

```bash
omniload ingest \
  --source-uri "file:///path/to/data.csv" \
  --source-table "data" \
  --dest-uri "elasticsearch://localhost:9200?secure=false" \
  --dest-table "myindex" \
  --incremental-strategy replace
```

:::{tip}
Use `--incremental-strategy replace` to clear an existing index before loading. Without it, a filesystem-family source appends to the index. The target index will be created automatically if it doesn't exist.
:::
