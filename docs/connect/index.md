(connectors)=
(adapters)=
(sources)=
(destinations)=
(sources-and-destinations)=

# Connectors

:::{div} sd-text-muted
Copy data between any source and any destination.
:::

Browse connectors by category or inspect the connector matrix below.
Feel free to [create an issue][Issues] if you'd like to see support for another source or destination.

## Categories

:::::{grid} 2 3 3 5
:gutter: 2
:padding: 0

::::{grid-item-card}
:link: connectors-api
:link-type: ref
:img-top: /_static/logo/category-api.svg
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
API
::::

::::{grid-item-card}
:link: connectors-database
:link-type: ref
:img-top: /_static/logo/category-database.svg
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
Database
::::

::::{grid-item-card}
:link: connectors-filesystem
:link-type: ref
:img-top: /_static/logo/category-filesystem.svg
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
Filesystem
::::

::::{grid-item-card}
:link: connectors-stream
:link-type: ref
:img-top: /_static/logo/category-stream.svg
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
Stream
::::

::::{grid-item-card}
:link: connectors-format
:link-type: ref
:img-top: /_static/logo/category-format.svg
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
Format
::::
:::::

(connector-matrix)=
## Connector matrix

<table>
    <tr style="text-align: left;">
        <th style="width: 8em">Database</th>
        <th style="width: 5em">Source</th>
        <th style="width: 5em">Destination</th>
    </tr>
    <tr>
        <td>AMQP</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>BigQuery</td>
        <td>✅</td>
        <td>✅</td>
    </tr>
    <tr>
        <td>ClickHouse</td>
        <td>✅</td>
        <td>✅</td>
    </tr>
    <tr>
        <td>CrateDB</td>
        <td>✅</td>
        <td>✅</td>
    </tr>
    <tr>
        <td>Databricks warehouse</td>
        <td>✅</td>
        <td>✅</td>
    </tr>
    <tr>
        <td>Delta Lake</td>
        <td>✅</td>
        <td>✅</td>
    </tr>
    <tr>
        <td>IBM Db2</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>DuckDB</td>
        <td>✅</td>
        <td>✅</td>
    </tr>
    <tr>
        <td>DynamoDB</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>Elasticsearch</td>
        <td>✅</td>
        <td>✅</td>
    </tr>
    <tr>
        <td>Exasol</td>
        <td>✅</td>
        <td>-</td>
    </tr>
     <tr>
        <td>GCP Spanner</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>Local CSV file (CSV-only alias of the local file connector)</td>
        <td>✅</td>
        <td>✅</td>
    </tr>
    <tr>
        <td>Local files (CSV, Feather, JSON, JSONL, ORC, Parquet, Vortex, XLSX and YAML written; more formats read only)</td>
        <td>✅</td>
        <td>✅</td>
    </tr>
    <tr>
        <td>Microsoft SQL Server</td>
        <td>✅</td>
        <td>✅</td>
    </tr>
    <tr>
        <td>MongoDB</td>
        <td>✅</td>
        <td>✅</td>
    </tr>
    <tr>
        <td>MotherDuck</td>
        <td>✅</td>
        <td>✅</td>
    </tr>
    <tr>
        <td>MySQL</td>
        <td>✅</td>
        <td>✅</td>
    </tr>
    <tr>
        <td>Oracle</td>
        <td>✅</td>
        <td>❌</td>
    </tr>
    <tr>
        <td>Postgres</td>
        <td>✅</td>
        <td>✅</td>
    </tr>
     <tr>
        <td>Amazon Redshift</td>
        <td>✅</td>
        <td>✅</td>
    </tr>
    <tr>
        <td>SAP HANA</td>
        <td>✅</td>
        <td>❌</td>
    </tr>
    <tr>
        <td>Snowflake</td>
        <td>✅</td>
        <td>✅</td>
    </tr>
    <tr>
        <td>SQLite</td>
        <td>✅</td>
        <td>✅</td>
    </tr>
    <tr>
        <td>Trino</td>
        <td>✅</td>
        <td>✅</td>
    </tr>
    <tr>
        <td>Turso</td>
        <td>✅</td>
        <td>✅</td>
    </tr>
    <tr style="text-align: left;">
        <th style="width: 8em">Platform</th>
        <th style="width: 5em">Source</th>
        <th style="width: 5em">Destination</th>
    </tr>
    <tr>
        <td>Adjust</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>Airtable</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>Amazon Kinesis</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>Amazon SQS</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>Apache Kafka</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>AppsFlyer</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>App Store</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>Asana</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>Attio</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>Azure Blob Storage</td>
        <td>✅</td>
        <td>✅</td>
    </tr>
    <tr>
        <td>Azure Data Lake Storage (Gen2)</td>
        <td>✅</td>
        <td>✅</td>
    </tr>
    <tr>
        <td>Chess.com</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>Facebook Ads</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>GitHub</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>Gorgias</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>Google Sheets</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>Google Ads</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>Google Analytics</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>IBM MQ</td>
        <td>✅</td>
        <td>-</td>
    </tr>
     <tr>
        <td>Klaviyo</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>LinkedIn Ads</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>MQTT</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>NATS</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>Notion</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>Personio</td>
        <td>✅</td>
        <td>-</td>
    </tr>
     <tr>
        <td>Phantombuster</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>Pipedrive</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>Pulsar</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>Redis Streams</td>
        <td>✅</td>
        <td>-</td>
    </tr>
     <tr>
        <td>S3</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>Salesforce</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>Shopify</td>
        <td>✅</td>
        <td>-</td>
    </tr>
     <tr>
        <td>Slack</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>Smartsheet</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>Solidgate</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>Stripe</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>TikTok Ads</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>WebSocket</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>Zendesk</td>
        <td>✅</td>
        <td>-</td>
    </tr>
    <tr>
        <td>ZeroMQ</td>
        <td>✅</td>
        <td>-</td>
    </tr>
</table>


```{toctree}
:maxdepth: 1
:hidden:
filesystem/index
database/index
stream/index
api/index
format/index
```


[Issues]: https://github.com/panodata/omniload/issues
