(source-destination-uris)=

# Source & destination URIs

Every omniload run has a source URI and a destination URI. The URI scheme
selects the connector, and the rest of the URI carries the connection details
that connector needs. The same syntax works for databases, warehouses, SaaS
APIs, filesystems, and message brokers.

Here is an example source URI for PostgreSQL:

```text
postgresql://admin:admin@localhost:8837/web?sslmode=disable
```

| Part | Value | Meaning |
|---|---|---|
| `postgresql` | scheme | Selects the PostgreSQL connector. |
| `admin:admin` | userinfo | The username and password. |
| `localhost:8837` | host and port | Where the server is reachable. |
| `web` | path | The database name. |
| `sslmode=disable` | query | Connector-specific connection options. |

A destination URI uses the same form. For example,
`duckdb:///./warehouse.duckdb` writes to a local DuckDB file, and
`bigquery://my-project?credentials_path=/path/to/service/account.json` writes to
BigQuery.

Connector pages document their own scheme, required parameters, and optional
query parameters. Start at the {ref}`connector catalog <connectors>` for the
full list. Because omniload uses [dlt] and [SQLAlchemy] underneath for many
connectors, their documented connection URIs work directly in omniload too.

:::{note}
A URI usually carries credentials. Pass it as an environment variable or
secret in automated jobs rather than committing it to a repository.
:::

## IPv6 addresses

Hostnames that resolve to IPv6 need no special syntax. When the host is an IPv6
literal, enclose it in square brackets as required by RFC 3986, and place the
port after the closing bracket:

```text
postgresql://admin:admin@[::1]:8837/web?sslmode=disable
```

Without a port, write the bracketed literal directly after the scheme's
`://`, for example `redis-streams+mqb://[2001:db8::1]`.

The same syntax applies to connectors that take a host or broker address as a
query parameter value, such as Kafka's `bootstrap_servers` and the `endpoint_url`
of S3-compatible storage:

```text
kafka://?bootstrap_servers=[::1]:9092&group_id=test
s3://?endpoint_url=http://[::1]:9000
```

If a client requires it, percent-encode the brackets in a query value as `%5B`
and `%5D`.

[dlt]: https://github.com/dlt-hub/dlt
[SQLAlchemy]: https://www.sqlalchemy.org/
