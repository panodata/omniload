(connector-taxonomy)=

# Connector and ecosystem taxonomy

This page defines the terms omniload uses for connector categories and the
ecosystem around them, and maps those terms to the connector catalog.

## Connector categories

- **File format**: the encoding or layout of a single file, such as CSV,
  Parquet, Avro, ORC, or XLSX. Formats are read and written through
  filesystem-family connectors; a format is not a separate source or
  destination connector.
- **Filesystem**: a storage location and protocol for files, from local paths
  and network protocols such as SFTP and SMB to object storage. Filesystem
  connectors share format readers and reader hints.
- **Database**: a database system accessed through a database connection or
  SQL dialect, including operational databases. The catalog also groups
  analytical **data warehouses** and search engines with database-family
  connectors because they use the same SQL source and destination paths.
- **Data warehouse**: an analytical database optimized for large-scale
  querying and reporting, such as BigQuery, Redshift, Snowflake, or a
  Databricks warehouse. It is a subgroup of the Database category.
- **Stream**: a message broker, event streaming platform, or messaging
  protocol that emits records continuously, such as Kafka, Kinesis, AMQP, or
  MQTT.
- **Service**: a network-accessible application API, typically hosted as a
  cloud/SaaS product (for example Stripe or Salesforce) or provided as a
  public or self-hosted HTTP API. The catalog lists these under **API** because
  the connector uses the service's HTTP API.
- **Open table format**: a table layer over data files with a metadata
  transaction log for schema and versions, such as Delta Lake. The catalog
  groups it under Filesystem because tables are addressed through storage.

## Catalog mapping

| Taxonomy term | Catalog location |
|:--------------|:-----------------|
| File formats | {ref}`Format <connectors-format>` |
| Filesystems, cloud storage, open table formats | {ref}`Filesystem <connectors-filesystem>`, with Open table formats and Cloud storage sections |
| Databases, data warehouses, search engines | {ref}`Database <connectors-database>`, with Databases, Data warehouses, and Search engines sections |
| Streams | {ref}`Stream <connectors-stream>` |
| Services | {ref}`API <connectors-api>` |

## Related ecosystem topics

These topics describe the wider data ecosystem rather than connector
categories:

- **Cloud storage**: object storage services such as Amazon S3, Google Cloud
  Storage, Azure Storage, Cloudflare R2, and Oracle Cloud. They are connectors
  in the Filesystem category, not a separate category.
- **Pipeline frameworks**: tools that schedule and orchestrate data workflows.
  omniload embeds [dlt] as its loading engine and exposes one ingest request
  that an external orchestrator or scheduler can invoke.
- **Metrics, telemetry, and logs**: observability data about systems and
  workloads. omniload logs to the console and can send run summaries through
  {ref}`notifications <notifications>`; it does not define a connector
  category for observability backends.

[dlt]: https://github.com/dlt-hub/dlt
