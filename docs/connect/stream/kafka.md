(kafka)=

# Kafka

[Apache Kafka](https://kafka.apache.org/) is a distributed event streaming platform used by thousands of companies for high-performance data pipelines, streaming analytics, data integration, and mission-critical applications.

omniload consumes from Apache Kafka via {ref}`mq-bridge <mq-bridge>`.

## URI format

```text
kafka+mqb://localhost:9092?group_id=omniload
```

The authority is the Kafka broker list (comma-separated for a cluster), and `--source-table`
supplies the **topic**. `group_id` is the consumer group ID: the durable cursor that tracks
committed offsets across runs. Omit it for an ephemeral subscriber that only reads messages
arriving from now on. Common options: `username` / `password` for SASL authentication,
`tls.required=true` plus `tls.ca_file` / `tls.cert_file` / `tls.key_file` for TLS and mTLS,
and `consumer_options` for extra librdkafka settings. See
{ref}`mq-bridge <mq-bridge>` for the full option reference and delivery semantics.

### Transfer parameters

These drive the consume loop and are not forwarded to Kafka:

- `max_messages`: upper bound of messages drained per run, defaults to 100000.
- `idle_timeout_ms`: how long to wait for new messages before stopping, defaults to 2000.
- `batch_size`: messages fetched per poll, defaults to 500.
- `format`: `json` (default) decodes the payload as JSON and stores its top-level keys as
  columns plus `_mqb_id` and `_mqb_metadata`; `text` stores the raw text under a `value` column.

Delivery is commit-after-load: offsets are acknowledged only after the load commits, and the
resource merges on `_mqb_id`, so redelivered messages are deduplicated.

### Kafka event layouts

For jobs migrating from the previous native Kafka source, the mq-bridge connector also accepts
its decoding options:

- `value_type=json` decodes the Kafka payload as JSON; `key_type=json` decodes the message key
  when the transport exposes it.
- `select` picks one event field, with `select=value` relaying the decoded payload only.
- `include` keeps a comma-separated list of event fields: `partition`, `topic`, `key`, `offset`,
  `ts`, `data` (or `value`).
- `format=standard_v1` / `standard_v2` / `flexible` selects the legacy event layout.
  `include` and `select` automatically select `flexible`.

These layouts use the authoritative `topic`, `partition`, and `offset` from mq-bridge, which
the connector enables automatically. mq-bridge does not expose the Kafka record key or broker
timestamp, so `key` and `ts` are null unless the transport provides them through metadata.

## Examples

### Kafka to DuckDB

Transfer data using the default mq-bridge JSON layout into DuckDB. The result is a table in
`kafka.duckdb` with the payload's top-level JSON keys as columns plus `_mqb_id` and
`_mqb_metadata`:

```sh
omniload ingest \
    --source-uri 'kafka+mqb://localhost:9092?group_id=omniload' \
    --source-table 'my-topic' \
    --dest-uri 'duckdb:///kafka.duckdb' \
    --dest-table 'demo.kafka'
```

```sh
duckdb kafka.duckdb 'SELECT * FROM demo.kafka WHERE sensor_id > 1;'
```

### Kafka to PostgreSQL

Transfer data by selecting the decoded Kafka event `value` into a PostgreSQL destination:

```sh
echo '{"sensor_id":1,"ts":"2025-06-01 10:00","reading":42.42}' | kcat -P -b localhost -t demo
```

```sh
omniload ingest \
  --source-uri 'kafka+mqb://localhost:9092?group_id=omniload&value_type=json&select=value' \
  --source-table 'demo' \
  --dest-uri 'postgres://postgres:postgres@localhost:5432/?sslmode=disable' \
  --dest-table 'public.kafka_demo'
```

The result is a `public.kafka_demo` table using the Kafka event `value`'s top-level JSON keys as
table columns, plus `_mqb_id` and `_mqb_metadata`:

```sh
psql "postgresql://postgres:postgres@localhost:5432/" \
  -c '\d+ public.kafka_demo' \
  -c 'select * from public.kafka_demo;'
```

```text
       Table "public.kafka_demo"

    Column    |           Type           |
--------------+--------------------------+
 sensor_id    | bigint                   |
 ts           | timestamp with time zone |
 reading      | double precision         |
 _dlt_load_id | character varying        |
 _dlt_id      | character varying        |
 _mqb_id      | character varying        |
```

:::{note}
The previous native Kafka source (`kafka://`) remains available for existing jobs, but the
mq-bridge flow above is the canonical Kafka connector.
:::
